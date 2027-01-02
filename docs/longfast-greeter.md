# LongFast greeter

The plugin can welcome neighbors that your radio hears directly on the public LongFast channel. It is off by default and has two separate switches: one to observe, one to transmit. It uses the gateway's existing radio link. Observation needs the TCP or serial transport, because HTTP cannot receive. Greetings need TCP on a host with non-blocking socket writes, such as Linux; over serial every attempt ends as `not_sent`.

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
| `ignored_packets` | Packets that did not prove a direct hearing, by reason. `relayed` had a usable `hopStart` and shows a relay, `hops_unknown` had no usable `hopStart`. `channel_load_not_local` and `stale_channel_load` are refused utilization reports |
| `channel_load` | Channel utilization the radio reported, and the share of listening time during which it was known |

Before transmitting, compare `would_greet` and `observed_hours` with `channel_load`. A greeting is at most 180 bytes, which takes LongFast roughly two seconds to send. If `known_share_of_observed_time` is low, the radio is not reporting its load or its clock is not set, and most greetings would be suppressed.

## Greet

```sh
hermes -p <profile> config set plugins.entries.hermes-meshtastic.settings.longfast_greeter_public_greetings true
```

Both switches must be on. Neighbors already learned or counted in passive mode are not greeted afterwards. Set either switch to `false` to stop; the gateway also checks them immediately before each transmission. Disabling the plugin stops greetings in the same way.

Use `hermes config set` to stop, rather than editing `config.yaml` by hand. If the file is not valid YAML, Hermes may keep the last settings it could read, and the greeter goes on with them.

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

A new neighbor is welcomed to the neighborhood or area. This is the only greeting that introduces the station and says it is automated:

```text
Ridge Runner, welcome to the neighborhood. Base One here, your automated local ears. Take it easy out there.
```

A returning neighbor gets no second introduction, and nothing about how long it was silent:

```text
Ridge Runner, good to hear you on this stretch of the mesh again. We'll leave the porch light on.
```

The station name is the adapter's `node_name`, or `Hermes`. The advertised name is reduced to letters, digits, spaces and `-_'`, and added locally. It is a label, never an identity.

**Strangers can trigger greetings on purpose.** Node IDs and names on a public channel are not authenticated, and anyone in range can invent them. Your station then repeats the chosen name on the air, whatever it says, as often as the cooldown and hourly cap allow. There is no daily cap. Invented nodes can also fill all 2000 [stored entries](#stored-data), after which real newcomers are ignored as `neighbor_store_full`.

The opening is picked from a few authored ones. The closing sentence comes from the profile's configured model, in a single request without tools, history or memory. The request contains nothing about the neighbor, not even whether it is new. An authored sentence is used instead if the model fails, is slow, repeats its last sentence, or returns anything but one plain sentence. The same happens if that sentence uses words that would greet twice, introduce the station, or make claims about reception, places, travel, time or weather. This is a word filter, not a judgment of meaning. If the closing sentence does not fit the packet, the opening is sent alone.

Openings and closing sentences vary separately: neither is used twice in a row while the gateway process runs. Either may come back later.

## Who counts as a neighbor

The radio must use the LongFast modem preset, and exactly one enabled channel must have the default LongFast name and the public default key. The channel index does not matter. The greeter reads this from the configuration the radio sent when it connected and never changes it. Otherwise it stays idle and says why in `status`.

`verified` covers the preset, name and key, not the frequency. A radio with another frequency slot or an override frequency is still `verified`, and its greetings go out there. If another client changes the radio's channels while the gateway is connected, the plugin may not notice until it reconnects.

A packet counts only if it is a decoded broadcast on that channel, arrived over LoRa with a signal report, and shows a positive `hopStart` equal to `hopLimit`. Packets that were relayed, came through MQTT or the network, lack hop information, were received before the link opened, are more than two minutes old or have no receive time are ignored. So are direct messages and the SDK's node cache. Nodes configured to send with zero hops cannot be told apart from older senders and are never greeted.

- **New:** first heard after the learning period.
- **Returning:** not heard directly for `return_days`, counted from the last hearing rather than the last greeting. At least 90 percent of that time must have been spent listening.
- **Regular:** everyone else. Silent.

If listening stops for more than ten minutes, for example through a restart or lost link, a silent period as long as the gap follows, up to `learning_hours`. A different radio, or a clock set back by more than ten minutes, starts learning again. So downtime does not cause a wave of welcomes, and someone who arrives during a silent period is learned as a regular.

A candidate that is suppressed is not greeted later. One without a known name has 30 minutes of listening time to advertise it, counted from when it became a candidate. Further packets without a name do not extend that. Changing either switch ends it, and so does any return to silent learning, such as raising `learning_hours` above the time already observed. The candidate is then a regular, even if you lower the value again. Waiting candidates are kept in memory only: a gateway restart ends the wait, while a short reconnect by the SDK does not.

## Delivery

A greeting is one plain-text packet with a hop limit of zero: neighbors hear it and nobody relays it. The neighbor is saved before the model is called. Each candidate has at most one attempt.

After the model wait, the thread that submits the greeting checks the switches, connection, preset, channel, learning period and utilization again. Last of all, directly before the write, it checks the time limits. The write itself never waits. The greeting is given up, not postponed, if:

- more than two minutes have passed since the radio received the packet that led to the greeting. Time spent saving, waiting for the model or suspended counts, and the limit applies to the host's wall clock and its monotonic clock alike. For a candidate that had to wait for its name, this is the packet after which the name was known
- 15 seconds have passed since submission began, or the gateway is stopping
- the SDK has reconnected since the neighbor was heard, even if the link is up again
- a chat message is being sent, or the radio has fewer than two free queue slots
- the radio has not reported its queue on the current connection
- the connection does not accept the whole packet at once
- the installed Meshtastic SDK is not a 2.7 release
- the opening alone is longer than the adapter's `text_chunk_bytes`, which can happen if you set it below the default of 180

The model is not asked if the packet is already too old after saving, if the opening does not fit, or if the transport cannot send greetings.

After a reconnect the radio must also report its utilization again. A queue report that is already there when the plugin first notices the new connection may come from the old one, so it does not count. That can also discard a valid early report: greetings are then skipped, not retried, until the radio sends another. A queue report is a snapshot, not a reservation, and the slots it shows may be taken by the time the packet reaches the radio.

Firmware that never reports its queue never gets a greeting; whether 2.6.11 reports it has not been verified on a radio. The gateway log gives the reason for every `not_sent`, without naming the neighbor.

If a connection takes only part of a packet, the plugin closes it so that the rest cannot corrupt a chat message. The SDK then reconnects, and a chat message sent at that moment can fail. The greeting is not repeated.

Once the operating system has accepted the packet, it cannot be recalled. A slow network, the radio's own queue or a busy channel can still delay it, even past a change of settings.

| Outcome | Meaning |
| --- | --- |
| `submitted` | The operating system accepted the whole packet for the radio. This is not proof that the radio sent it or that anyone heard it |
| `unconfirmed` | The write started but may be incomplete. Never repeated |
| `not_sent` | Refused before the write, see above |
| `not_saved` | The neighbor could not be saved, so nothing was sent |
| `withdrawn_disabled`, `withdrawn_destination`, `withdrawn_learning`, `withdrawn_channel_load` | The switches, the connection or channel, the learning period, or the utilization changed during the wait |
| `withdrawn_stale` | The neighbor was heard more than two minutes ago, or a clock ran backwards |

Utilization must have been reported within ten minutes, on both clocks, and be below the limit. Only the radio's own reports count. A packet with the local node number is refused if it carries a signal report (RSSI or SNR), came over LoRa, MQTT or the network, or shows a relay. That keeps out reports visibly received from elsewhere. It does not authenticate the rest: a forged packet without any such trace would be believed. Whether firmware passes forged packets on to the gateway has not been tested.

Packet ages rely on the receive time set by the radio, in whole seconds. If its clock runs behind the host's, packets look older and greetings are refused early; if it runs ahead by up to two minutes, time the packet spent at the radio goes unnoticed. Cooldown and hourly cap count listening time and survive restarts, so they never run faster than the clock.

## Stored data

The profile's plugin state holds up to 2000 node IDs with two timestamps each, the local node number and aggregate counters. It holds no names, messages, locations or signal reports. When full, it forgets only a neighbor already absent for `return_days`; if there is none, additional nodes are ignored.

If the saved state is unreadable, the greeter stays silent and leaves the file alone. To start over, stop the gateway and remove the plugin's `state.json` under `plugin-data` in the profile directory. Learning then begins again.
