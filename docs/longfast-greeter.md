# LongFast greeter

The plugin can welcome neighbors that your radio hears directly on the public LongFast channel. It is off by default and has two separate switches: one to observe, one to transmit. It uses the gateway's existing radio link, so it needs the TCP or serial transport. HTTP cannot receive.

The greeter does not open public chat. It starts no agent turn, grants no tool or command, and leaves the DM and group policies as they are. Someone who answers a greeting on LongFast gets no reply unless you separately allow that channel.

## Observe first

With the plugin installed and enabled for the profile:

```sh
hermes -p <profile> config set plugins.entries.hermes-meshtastic.settings.longfast_greeter_enabled true
```

A running gateway rereads these settings within a minute. In this passive mode the greeter never transmits, calls a model or queries the radio. It learns the current neighbors silently and counts whom it would have greeted under the same limits. Read the result at any time:

```sh
hermes -p <profile> meshtastic greeter
```

The command prints JSON from the profile's saved state, which is written at least every five minutes while listening. It never contacts the radio. The adapter probe carries the same report under `longfast_greeter`.

| Field | Meaning |
| --- | --- |
| `mode` | `off`, `passive` or `active` |
| `status` | `verified`, or why observation is paused |
| `problem` | Invalid settings or state that could not be read or saved |
| `observed_hours` | Time spent listening to a verified LongFast channel |
| `silent_learning_hours_left` | Listening still required before anyone counts as new or returning |
| `distinct_neighbors`, `neighbors_last_24h` | Neighbors heard directly |
| `new_neighbors`, `returning_neighbors` | Candidates after learning |
| `would_greet` | Candidates that passed every limit. In active mode these are greeting attempts |
| `suppressed` | Candidates dropped: `channel_busy`, `channel_load_unknown`, `cooldown`, `hourly_cap`, `no_name` |
| `greeting_outcomes` | Active mode only, see [Delivery](#delivery) |
| `ignored_packets` | Packets that did not prove a direct hearing, by reason |
| `channel_load` | Channel utilization the radio reported, and the share of listening time during which it was known |

Before transmitting, compare `would_greet` and `observed_hours` with `channel_load`. A greeting is at most 180 bytes, which takes LongFast roughly two seconds to send. If `known_share_of_observed_time` is low, the radio is not reporting its load or its clock is not set, and most greetings would be suppressed.

## Greet

```sh
hermes -p <profile> config set plugins.entries.hermes-meshtastic.settings.longfast_greeter_public_greetings true
```

Both switches must be on. Neighbors already learned or counted in passive mode are not greeted afterwards. Set either switch to `false` to stop; the gateway also checks them immediately before each transmission. Disabling the plugin stops greetings in the same way.

| Setting (`longfast_greeter_…`) | Default | Range |
| --- | --- | --- |
| `enabled` | `false` | |
| `public_greetings` | `false` | |
| `learning_hours` | 24 | 1 to 720 |
| `return_days` | 7 | 1 to 365 |
| `cooldown_minutes` | 15 | 5 to 1440 |
| `max_per_hour` | 2 | 1 to 6, whole |
| `max_channel_utilization` | 20 | 1 to 25 percent |

An invalid value turns the whole greeter off and is named in `problem`. Private messaging continues.

A greeting looks like this:

```text
Ridge Runner, welcome to LongFast. Base One here, an automated station. Solid copy on this end.
```

The station name is the adapter's `node_name`, or `Hermes`. Only the last sentence comes from the profile's configured model, in a single request without tools, history or memory. The request contains nothing about the neighbor. If the model fails, is slow, or returns anything but one plain sentence, an authored sentence is used. The advertised name is reduced to letters, digits, spaces and `-_'`, and added locally. It is a label, never an identity.

## Who counts as a neighbor

The radio must use the LongFast modem preset, and exactly one enabled channel must have the default LongFast name and the public default key. The channel index does not matter. The greeter reads this from the configuration the radio sent when it connected and never changes it. Otherwise it stays idle and says why in `status`.

A packet counts only if it is a decoded broadcast on that channel, arrived over LoRa with a signal report, and shows a positive `hopStart` equal to `hopLimit`. Packets that were relayed, came through MQTT or the network, lack hop information, were received before the link opened, are more than two minutes old or have no receive time are ignored. So are direct messages and the SDK's node cache. Nodes configured to send with zero hops cannot be told apart from older senders and are never greeted.

- **New:** first heard after the learning period.
- **Returning:** not heard directly for `return_days`, counted from the last hearing rather than the last greeting. At least 90 percent of that time must have been spent listening.
- **Regular:** everyone else. Silent.

If listening stops for more than ten minutes, for example through a restart or lost link, a silent period as long as the gap follows, up to `learning_hours`. A different radio or a clock set back starts learning again. So downtime does not cause a wave of welcomes, and someone who arrives during a silent period is learned as a regular.

A candidate that is suppressed is not greeted later. One without a known name has 30 minutes to advertise it.

## Delivery

A greeting is one plain-text packet with a hop limit of zero: neighbors hear it and nobody relays it. The neighbor is saved before the model is called. The switches, link, preset, channel and utilization are checked again after the wait, and the channel once more in the thread that submits. Each candidate has at most one attempt.

| Outcome | Meaning |
| --- | --- |
| `submitted` | The radio link accepted the packet. This is not proof that anyone heard it |
| `unconfirmed` | Submission started but could not be confirmed. Never repeated |
| `not_sent` | Refused before submission, for example because the radio's queue was full |
| `not_saved` | The neighbor could not be saved, so nothing was sent |
| `withdrawn_disabled`, `withdrawn_destination`, `withdrawn_channel_load` | Conditions changed during the wait |

Utilization must have been reported within ten minutes and be below the limit. Cooldown and hourly cap count listening time and survive restarts, so they never run faster than the clock.

## Stored data

The profile's plugin state holds up to 2000 node IDs with two timestamps each, the local node number and aggregate counters. It holds no names, messages, locations or signal reports. When full, it forgets only a neighbor already absent for `return_days`; if there is none, additional nodes are ignored.

If the saved state is unreadable, the greeter stays silent and leaves the file alone. To start over, stop the gateway and remove the plugin's `state.json` under `plugin-data` in the profile directory. Learning then begins again.
