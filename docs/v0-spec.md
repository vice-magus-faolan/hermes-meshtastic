# Hermes Meshtastic Platform Plugin — V0 Specification

## Purpose

Define an implementation-ready V0 contract for a Hermes-native Meshtastic platform plugin. This spec resolves open decisions in `docs/requirements.md` so implementation and review can anchor to one baseline.

## Scope and non-scope

### In scope (V0)
- Native Hermes platform registration (`plugin.yaml`, `register(ctx)`, adapter hooks)
- Serial transport
- Send-only HTTP transport (separate from the TCP/protobuf port)
- TCP transport via the Meshtastic Python library
- Inbound DM and group/channel message handling
- Outbound plain-text-only delivery
- UTF-8 byte-aware chunking and pacing for radio-safe sends
- Deny-by-default DM/group authorization with allowlist support
- Mention gating for group traffic
- Session mapping that preserves Meshtastic identity and reply targets
- Operator-visible transport and activity diagnostics

### Deferred (not V0)
- MQTT transport
- Pairing approval workflow
- Media upload/download
- Rich markdown rendering
- Multi-account runtime support (single account is acceptable in V0)
- Automatic radio/device mutation beyond explicit setup operations

## Architecture decisions

1) Hermes-native plugin boundary
- Reuse MeshClaw behavior as reference only.
- Do not import OpenClaw runtime coupling, pairing store semantics, or session internals.

2) Transport policy
- `transport=serial`, `transport=http`, and `transport=tcp` are valid transport values in V0.
- `transport=meshtastic_tcp` is accepted as a compatibility alias and normalizes to `tcp`.
- MQTT is explicitly deferred.

3) Authorization model
- DM and group paths are deny-by-default unless explicitly opened.
- Supported policy values:
  - `disabled`
  - `open`
  - `allowlist`
- When policy is `allowlist`, allowlist entries are required and strictly validated.
- Group flows support require-mention gating and optional sender allowlisting.
- `require_mention` is deny-by-default: if payload metadata lacks mention signals, the configured `node_name` is the only textual fallback; without either signal the message is dropped.
- The adapter excludes slash commands from groups and does not opt in to `/update`. Private sender admission is not administrator authorization; configure Hermes command access and model tools independently.

4) Session mapping model
- DM sessions key by peer node identity.
- Group sessions key by `(channel, sender)` identity, not shared channel-wide context.
- Normalized inbound envelope must preserve sender ID, sender name, channel index/name, DM-vs-group, reply target, and raw payload context.

5) Outbound target contract
- Canonical target forms:
  - `node/!<8hex>`
  - `channel/<index>`
- Optional platform prefix accepted and normalized:
  - `meshtastic:node/!<8hex>`
  - `meshtastic:channel/<index>`
- Malformed targets fail with explicit validation errors.

6) Outbound text behavior
- Plain text only.
- Reject attachments/media/rich payload variants.
- Normalize text for safe send (newline normalization, control-character stripping, empty-content rejection).
- Replies are display text, not a reversible encoding. Normalization and trimming around chunk boundaries can lose whitespace even when every chunk arrives in order.
- Chunking is UTF-8 byte-based with a hard maximum of 200 bytes per chunk.
- Default chunk sizing and pacing:
  - `text_chunk_bytes`: 180
  - hard ceiling: 200
  - `chunk_delay_seconds`: 1.5

7) Failure and retry semantics
- Delivery errors include chunk index and chunk count context.
- Retry only when submission is known not to have started and no earlier chunk was accepted.
- Never replay the whole reply or send a fallback after a partial or uncertain submission.
- Gateway ledger redeliveries carry a "may be a duplicate" marker. Send one only when this process proved the original reached nothing, and then send the original text without the marker. Refuse every other marked redelivery without touching the radio, and report a non-retryable failure.
- Local transport acceptance is not evidence of radio reception or that anyone read the reply.

8) Observability
- Probe/status output must include at minimum:
  - running/stopped state
  - transport type and address/path
  - transport connected health
  - reconnect attempts / keepalive failure counters
  - last inbound activity
  - last outbound activity
  - last successful probe
  - last probe failure
  - last error

9) Optional LongFast greeter
- Off by default; observation and public greetings are enabled separately. Behavior and limits are specified in [LongFast greeter](longfast-greeter.md).
- It observes packets the adapter already receives and never configures or queries the radio.
- It is the only path that transmits without a request: one plain-text, zero-hop packet to the verified public LongFast channel, never repeated. It opens no session and does not change DM, group or outbound target authorization.

## Configuration contract (V0)

For a private TCP profile, set `MESHTASTIC_DM_ALLOWLIST=!89abcdef` in the gateway environment and use the same peer in the adapter configuration. The environment variable is the native gateway's sender list; a YAML adapter allowlist alone does not grant gateway access. Leave allow-all disabled. Example `config.yaml`:

```yaml
platforms:
  meshtastic:
    enabled: true
    extra:
      transport: tcp
      tcp_host: radio.example.invalid
      dm_policy: allowlist
      dm_allowlist: ["!89abcdef"]
      group_policy: disabled
platform_toolsets:
  meshtastic: []
```

For env-only setup, use the [README example](../README.md#private-messaging). Keep the chat-only profile free of additional tools and command grants, and verify effective tool exposure after changing its configuration.

`PlatformConfig.extra` fields:
- Required/common:
  - `transport`: `serial | http | tcp`
- Serial path:
  - `serial_path` required when `transport=serial`
  - `http_base_url` forbidden when `transport=serial`
  - `tcp_host` forbidden when `transport=serial`
  - non-default `tcp_port` forbidden when `transport=serial`
- HTTP path:
  - `http_base_url` required when `transport=http`
  - `serial_path` forbidden when `transport=http`
  - `tcp_host` forbidden when `transport=http`
  - non-default `tcp_port` forbidden when `transport=http`
- TCP path:
  - `tcp_host` required when `transport=tcp`
  - `tcp_port` optional and defaults to `4403`
  - `serial_path` forbidden when `transport=tcp`
  - `http_base_url` forbidden when `transport=tcp`
- Optional behavior controls:
  - `node_name`
  - `dm_policy`
  - `group_policy`
  - `dm_allowlist`
  - `allowed_channels`
  - `group_sender_allowlist`
  - `require_mention`
  - `text_chunk_bytes` (1..200)
  - `chunk_delay_seconds` (>0)

Validation must be strict and fail closed on invalid config.

## Acceptance criteria

A V0 implementation is acceptable when all conditions below are met:

1) Inbound routing
- Receives DM from authorized sender and routes to correct Hermes session.
- Receives group message from authorized channel/sender and routes to correct `(channel, sender)` session.
- Enforces mention gating when enabled.

2) Outbound behavior
- Sends plain-text replies to both DM and channel targets.
- Rejects unsupported non-text payloads with explicit non-retryable errors.
- Chunks long text by UTF-8 byte limits and applies pacing between chunks.

3) Reliability
- Connect/disconnect/probe lifecycle works for serial, HTTP, and TCP transports.
- Reconnect behavior is bounded and observable.
- Transport failures surface explicit diagnostics instead of silent drop.

4) Operator visibility
- Probe/status exposes required health/activity fields.
- Last error and last probe failure are inspectable for debugging.

5) Validation
- Config validation enforces transport-specific required/forbidden keys.
- Target normalization and malformed-target rejection are covered by tests.

## Review anchor

Canonical V0 spec path for implementation and review: `docs/v0-spec.md`.
