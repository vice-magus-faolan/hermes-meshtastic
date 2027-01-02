"""Exercise native PM install, enable and update, then test the runtime PM selected."""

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


def run(*args, capture=False, cwd=SCRATCH, env=None, timeout=90):
    return subprocess.run(
        [str(arg) for arg in args], stdin=subprocess.DEVNULL, cwd=cwd, text=True,
        check=True, capture_output=capture, timeout=timeout, env=env,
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
    assert not environment.resolve().is_relative_to(Path("/opt/runtime")), "core runtime"
    python = environment / "bin" / "python"
    assert os.access(python, os.X_OK), python
    return python


def run_installed(python, *args, **options):
    # Only the test runner is on PYTHONPATH. PM must provide Hermes and the SDK.
    run(python, *args, env={**os.environ, "PYTHONPATH": "/opt/check-tools"}, **options)


def main():
    home = Path(os.environ["HERMES_HOME"])
    assert home.parent == SCRATCH and not (home / "plugins" / KEY).exists()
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
    cli("enable", KEY)
    check_enabled(selected_python())

    marker = "\nUpdate fixture marker.\n"
    with (repo / "README.md").open("a", encoding="utf-8") as stream:
        stream.write(marker)
    second = commit(repo, "Advance update fixture")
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
    # The whole suite is one command and takes over a minute on a busy host.
    run_installed(
        python, "-m", "pytest", "-ra", "-p", "no:cacheprovider", "tests", cwd=SOURCE, timeout=300
    )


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
