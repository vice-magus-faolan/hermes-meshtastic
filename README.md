# Hermes Meshtastic

A native Hermes gateway plugin for short, plain-text Meshtastic conversations. Use TCP/protobuf or serial for two-way messaging. The HTTP transport can send but cannot receive, and its API URL is not the TCP/protobuf endpoint (normally port 4403).

## Install a versioned copy

This plugin targets stock Hermes v1.1.2 and is also tested on v1.0.8, v1.0.7 and v0.23.6. With the target profile's gateway stopped, install a trusted revision of the plugin repository using Hermes rather than linking a checkout or installing packages into its virtualenv by hand:

```sh
hermes -p <profile> plugins install <trusted-Git-URL> --ref <reviewed-commit> --no-enable
hermes -p <profile> plugins enable hermes-meshtastic
```

Approve the declared Meshtastic SDK, PyPubSub and Requests dependencies through Hermes package management. Check `hermes -p <profile> plugins list` in a fresh process before starting the profile's gateway. `hermes plugins validate <plugin-directory>` and `hermes plugins doctor <plugin-directory> --ci` check the plugin, not the radio link. A missing SDK is an installation failure, not a radio outage.

Before upgrading, record the installed Git commit and keep a copy of the profile configuration. With the gateway stopped, use `hermes -p <profile> plugins update hermes-meshtastic` for an install that follows a trusted branch. For a pinned install, select the next reviewed commit explicitly instead of assuming `update` will move the pin. Check the installed Git commit and enabled state before restarting. For rollback, reinstall the previous reviewed commit through Hermes and restore the matching configuration. When migrating from a manual install, preserve the old directory outside the discovery tree; do not overwrite it or enable both copies of the platform.

## Private messaging

Start with a dedicated profile, one peer and groups disabled. Set `MESHTASTIC_DM_ALLOWLIST` to the peer's canonical `!<8hex>` ID in the gateway environment, even when the adapter settings come from YAML. Hermes uses this variable for its sender gate; the adapter checks its own DM allowlist as well. Leave `MESHTASTIC_ALLOW_ALL_USERS` and the global allow-all setting unset. A display name is not an identity.

Do not grant radio senders slash-command administration. The adapter does not opt in to `/update`. For a chat-only profile, set the Meshtastic toolset selection to empty and leave MCP servers and unrelated plugins disabled. Inspect the effective tools for that profile before admitting a peer. An allowlist or concise system prompt does not restrict model tools.

An env-only TCP configuration uses these settings (substitute your own radio host and peer):

```dotenv
MESHTASTIC_TRANSPORT=tcp
MESHTASTIC_TCP_HOST=radio.example.invalid
MESHTASTIC_TCP_PORT=4403
MESHTASTIC_DM_POLICY=allowlist
MESHTASTIC_DM_ALLOWLIST=!89abcdef
MESHTASTIC_GROUP_POLICY=disabled
```

For YAML-backed configuration, keep `MESHTASTIC_DM_ALLOWLIST` in the gateway environment and put the remaining settings in the [YAML example](docs/v0-spec.md#configuration-contract-v0). Use `MESHTASTIC_SERIAL_PATH` for serial or `MESHTASTIC_HTTP_BASE_URL` for HTTP. Outbound targets are `node/!89abcdef` and `channel/0`; groups require a separate channel policy.

## Greet LongFast neighbors

An optional greeter can learn who is heard directly on the public LongFast channel and briefly welcome new and returning neighbors. Observation and public greetings are separate settings, both off by default. Neither opens public chat or changes who may message the agent. See [LongFast greeter](docs/longfast-greeter.md).

## Connection and delivery

A TCP probe uses the SDK link state, not cached node entries. Following link loss the adapter tries a bounded reconnect. Check the transport mode, address, last probe error, and reconnect count before changing configuration. A successful send means the local transport accepted the message, not that a peer received or read it. An uncertain send may have arrived: the adapter does not automatically replay partial or uncertain replies. Hermes' delivery ledger redelivers failed final replies with a "may be a duplicate" notice. Meshtastic sends such a redelivery only when this gateway process proved that the original never reached the radio, and then sends the original text once, without the notice. Proof is counted per final reply, so identical replies to the same peer are each recovered once at most. Any other redelivery is refused and stays recorded as failed. After a gateway restart the adapter no longer has that proof, so marked redeliveries are refused. A new reply that merely begins with notice text is sent unchanged. Stock Hermes redelivers through the same direct send call that tools and scheduled deliveries use, and passes no sign of which is which. So a direct send whose text begins with that notice is handled as a redelivery: it is refused unless it matches a final proven unsent, in which case that proof is used up.

Text is for display. The default is 180 UTF-8 bytes per chunk, with a hard ceiling of 200 and 1.5 seconds between chunks by default. Normalization and trimming at chunk boundaries may lose whitespace even when every chunk arrives in order. The plugin does not provide message framing, reassembly, media, MQTT, or pairing.

## Verify a committed revision

On Linux with Docker, Git, Bash and GNU `timeout`, run `bash scripts/verify [python] [hermes]` from a clean checkout (default Python 3.14, Hermes 1.1.2; also 1.0.8, 1.0.7 and 0.23.6). It uses a small tool image from `tests/Dockerfile`; set `VERIFY_IMAGE` to reuse a compatible local image. In one disposable non-root container with network access, it clones the pinned stock release and checks the tag's commit. It builds the runtime with the release's own package manager in tmpfs. Then it runs native PM install, enable and update from the committed archive, validation, both Doctor checks and pytest. Docker gets no host mounts, live profile, credentials or radio device. The Python argument selects the tool image's bootstrap Python, which clones Hermes and runs its package manager. The package manager then chooses the runtime that Hermes and the tests use; in all six jobs of the first CI run it chose Python 3.14.9. CI bootstraps v1.1.2 with Python 3.11 through 3.14, and v1.0.8, v1.0.7 and v0.23.6 with Python 3.14. A passing run is not proof of RF delivery.
