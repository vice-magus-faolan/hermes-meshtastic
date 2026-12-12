# Hermes Meshtastic

A native Hermes gateway plugin for short, plain-text Meshtastic conversations. Use TCP/protobuf or serial for two-way messaging. The HTTP transport can send but cannot receive, and its API URL is not the TCP/protobuf endpoint (normally port 4403).

## Install a versioned copy

This plugin targets Hermes v0.23.6. With the target profile's gateway stopped, install a trusted revision of the plugin repository using Hermes rather than linking a checkout or installing packages into its virtualenv by hand:

```sh
hermes plugins install <repository-or-file-URL> --ref <reviewed-tag-or-commit> --no-enable
hermes plugins enable hermes-meshtastic
```

Approve the declared Meshtastic SDK, PyPubSub and Requests dependencies through Hermes package management. Check `hermes plugins list` in the target profile before starting a gateway. A missing SDK is an installation failure, not a radio outage.

Keep the previous version and a backup of the profile configuration before upgrading. Stop the gateway, disable the old plugin and retain any old manually installed directory outside the plugin discovery tree before enabling the new copy. Do not overwrite an existing non-symlink install. For rollback, use the same install flow with the previous trusted revision (or restore your preserved legacy directory and its configuration if migrating from the old layout). Do not enable both copies of the Meshtastic platform together.

## Private messaging

Start with a dedicated profile, one peer in both Hermes' gateway sender allowlist and the plugin's DM allowlist, and groups disabled. Leave `MESHTASTIC_ALLOW_ALL_USERS` unset. Use the platform's verified sender ID in canonical `!<8hex>` form; a display name is not an identity. Do not grant radio senders slash-command administration. Keep host tools, MCP servers and unrelated plugins out of the radio profile; an allowlist or concise system prompt does not restrict agent tools. The adapter does not opt in to `/update`.

An env-only TCP configuration uses these settings (substitute your own radio host and peer):

```dotenv
MESHTASTIC_TRANSPORT=tcp
MESHTASTIC_TCP_HOST=radio.example.invalid
MESHTASTIC_TCP_PORT=4403
MESHTASTIC_DM_POLICY=allowlist
MESHTASTIC_DM_ALLOWLIST=!89abcdef
MESHTASTIC_GROUP_POLICY=disabled
```

Use `MESHTASTIC_SERIAL_PATH` for serial or `MESHTASTIC_HTTP_BASE_URL` for HTTP. For YAML and other settings, see the [V0 configuration contract](docs/v0-spec.md#configuration-contract-v0). Outbound targets are `node/!89abcdef` and `channel/0`; groups require a separate channel policy.

## Connection and delivery

A TCP probe uses the SDK link state, not cached node entries. Following link loss the adapter tries a bounded reconnect. Check the transport mode, address, last probe error, and reconnect count before changing configuration. A successful send means the local transport accepted the message, not that a peer received or read it. An uncertain send may have arrived: the adapter does not automatically replay partial or uncertain replies.

Text is for display. The default is 180 UTF-8 bytes per chunk, with a hard ceiling of 200 and 1.5 seconds between chunks by default. Normalization and trimming at chunk boundaries may lose whitespace even when every chunk arrives in order. The plugin does not provide message framing, reassembly, media, MQTT, or pairing.
