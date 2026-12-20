"""Exercise native PM publication and test the runtime it selected, all offline."""

import json
import os
import shutil
import stat
import subprocess
import sys
from pathlib import Path

SOURCE = Path("/source")
CORE = Path("/opt/hermes")
SCRATCH = Path("/scratch")
KEY = "hermes-meshtastic"
PYTHON_MINOR = f"{sys.version_info.major}.{sys.version_info.minor}"


def run(*args, capture=False, cwd=SCRATCH, env=None):
    return subprocess.run(
        [str(arg) for arg in args], stdin=subprocess.DEVNULL, cwd=cwd, text=True,
        check=True, capture_output=capture, timeout=90, env=env,
    ).stdout


def git(repo, *args, capture=False):
    return run("git", "-C", repo, *args, capture=capture)


def revision(repo):
    return git(repo, "rev-parse", "HEAD", capture=True).strip()


def commit(repo, message):
    git(repo, "add", "--all")
    git(repo, "-c", "user.name=Test Fixture", "-c", "user.email=fixture@example.invalid",
        "commit", "--quiet", "-m", message)
    return revision(repo)


def cli(*args):
    run(sys.executable, "-P", "-m", "hermes_cli.main", "plugins", *args)


def verify_checkout(installed, expected):
    assert installed.is_dir() and not installed.is_symlink(), installed
    assert revision(installed) == expected
    assert not git(installed, "status", "--porcelain=v1", capture=True)
    for name in ("plugin.yaml", "__init__.py", "pyproject.toml"):
        assert (installed / name).read_bytes() == (SOURCE / name).read_bytes(), name
    for path in (SOURCE / "mesh_gateway").glob("*.py"):
        assert (installed / "mesh_gateway" / path.name).read_bytes() == path.read_bytes(), path.name


def selected_python():
    # Use the environment published by PM, not the source test venv or cache seed.
    environments = set()
    for root in (SCRATCH, CORE):
        for path in root.rglob("facts.json"):
            if path.is_relative_to(SCRATCH / "source") or path.is_relative_to(SCRATCH / "fixture"):
                continue
            facts = json.loads(path.read_text(encoding="utf-8"))
            environment = facts.get("packages", {}).get("venv", {}).get("environment")
            if environment:
                environments.add(Path(environment))
    assert len(environments) == 1, f"Expected one PM-published environment, got {environments}"
    environment, = environments
    assert environment.is_absolute() and environment.is_dir(), environment
    assert environment.is_relative_to(SCRATCH) or environment.is_relative_to(CORE), environment
    assert environment.resolve() not in (Path("/opt/runtime"), Path("/opt/pm-seed"))
    python = environment / "bin" / "python"
    assert os.access(python, os.X_OK), python
    return python


def run_installed(python, *args, cwd=SCRATCH):
    # Only the test runner is on PYTHONPATH. PM must provide Hermes and the SDK.
    run(python, *args, cwd=cwd, env={**os.environ, "PYTHONPATH": "/opt/check-tools"})


def main():
    home = Path(os.environ["HERMES_HOME"])
    assert home.parent == SCRATCH and not (home / "plugins" / KEY).exists()
    # PM keeps its machine uv cache under HERMES_HOME. Stand in for a host whose
    # cache is already warm: the image's online stage resolved every core and
    # plugin source into the shipped cache, exactly as the Dockerfile warm-up does.
    machine_cache = home / "cache" / "uv"
    assert not machine_cache.exists(), machine_cache
    machine_cache.parent.mkdir(parents=True, exist_ok=True)
    machine_cache.symlink_to(CORE / "uv-cache", target_is_directory=True)
    # Disposable update source. Its first commit is built only from the exact
    # tested archive; the successor changes just an observable README marker.
    repo = SCRATCH / "fixture" / KEY
    shutil.copytree(SOURCE, repo, copy_function=shutil.copyfile)
    # copytree keeps the archive's read-only directory modes. Git only needs to
    # create .git at this disposable copy's root; /source stays immutable.
    repo.chmod(repo.stat().st_mode | stat.S_IWUSR)
    assert not os.access(SOURCE, os.W_OK), "candidate archive must stay read-only"
    git(repo, "init", "--quiet", "--initial-branch=main")
    first = commit(repo, "Candidate source snapshot")
    installed = home / "plugins" / KEY

    print(f"PM install from local Git fixture {first}", flush=True)
    cli("install", repo.as_uri(), "--yes-deps", "--no-enable")
    verify_checkout(installed, first)
    run(sys.executable, "-P", SOURCE / "scripts" / "verify-installed.py", "disabled", PYTHON_MINOR)
    try:
        cli("enable", KEY)
    except subprocess.CalledProcessError:
        report_uv_caches(machine_cache)
        raise
    check_enabled(selected_python())

    marker = "\nOffline update fixture marker.\n"
    with (repo / "README.md").open("a", encoding="utf-8") as stream:
        stream.write(marker)
    second = commit(repo, "Advance offline update fixture")
    assert first != second and revision(installed) == first
    print(f"PM update to local Git fixture {second}", flush=True)
    cli("update", KEY)
    verify_checkout(installed, second)
    assert (installed / "README.md").read_text(encoding="utf-8").endswith(marker)
    python = selected_python()
    run_installed(python, "-m", "hermes_cli.main", "plugins", "validate", SOURCE)
    run_installed(python, "-m", "hermes_cli.main", "plugins", "doctor", SOURCE, "--ci")
    run_installed(python, "-m", "hermes_cli.main", "plugins", "doctor", installed, "--ci")
    check_enabled(python)
    run_installed(python, "-m", "pytest", "-ra", "-p", "no:cacheprovider", "tests", cwd=SOURCE)


def report_uv_caches(machine_cache):
    # Bounded evidence for an offline admission failure: which uv caches exist
    # and which Git sources they hold. Names only; no file contents.
    print(f"uv machine cache {machine_cache} -> {machine_cache.resolve()}", file=sys.stderr)
    for root in (CORE, SCRATCH):
        for git_dir in sorted(root.rglob("git-v*")):
            if not git_dir.is_dir() or git_dir.is_relative_to(SCRATCH / "source"):
                continue
            for kind in ("db", "checkouts"):
                names = sorted(p.name for p in (git_dir / kind).glob("*"))
                print(f"uv {git_dir}/{kind}: {names[:40]}", file=sys.stderr)


def check_enabled(python):
    run_installed(python, "-P", SOURCE / "scripts" / "verify-installed.py", "enabled", PYTHON_MINOR)


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as exc:
        print(exc, file=sys.stderr)
        if exc.stdout:
            print(exc.stdout, end="")
        if exc.stderr:
            print(exc.stderr, end="", file=sys.stderr)
        raise SystemExit(exc.returncode if exc.returncode > 0 else 128 - exc.returncode) from exc
    except subprocess.TimeoutExpired as exc:
        print(exc, file=sys.stderr)
        raise SystemExit(124) from exc
