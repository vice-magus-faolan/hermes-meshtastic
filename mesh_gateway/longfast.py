"""Read-only evidence about the public LongFast channel and who was heard on it.

Everything here looks at state the SDK already holds or at a packet it just
delivered. Nothing queries, configures or transmits through the radio.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import math
from typing import Any
import unicodedata

_BROADCAST_NODE_NUM = 0xFFFFFFFF
# The public key every radio ships with, in its stored short form and expanded.
_PUBLIC_KEYS = (b"\x01", bytes.fromhex("d4f1bb3a20290759f0bcffabcf4e6901"))
# A radio stores an empty name for the channel it displays as its modem preset.
_LONGFAST_NAMES = ("", "LongFast")
_ROLE_DISABLED = 0
_PRESET_LONG_FAST = 0

# Oldest receive time still treated as happening now, and the largest lead
# tolerated between the radio's clock and this host's.
MAX_PACKET_AGE_SECONDS = 120
_MAX_NAME_BYTES = 32


@dataclass(frozen=True)
class LongFastRadio:
    """The local node and the one channel index verified as public LongFast."""

    node_num: int
    channel_index: int


def verify_longfast(client: Any) -> tuple[LongFastRadio | None, str]:
    """Identify the public LongFast channel by preset, name and key, never by index."""

    node = getattr(client, "localNode", None)
    node_num = getattr(node, "nodeNum", None)
    config = getattr(node, "localConfig", None)
    if not _is_node_num(node_num) or config is None or not config.HasField("lora"):
        return None, "radio_config_unavailable"
    if not config.lora.use_preset or config.lora.modem_preset != _PRESET_LONG_FAST:
        return None, "modem_preset_is_not_longfast"

    matches = [
        channel.index
        for channel in getattr(node, "channels", None) or ()
        if channel.role != _ROLE_DISABLED
        and channel.settings.name in _LONGFAST_NAMES
        and channel.settings.psk in _PUBLIC_KEYS
    ]
    if not matches:
        return None, "public_longfast_channel_missing"
    if len(matches) > 1:
        return None, "public_longfast_channel_ambiguous"
    return LongFastRadio(node_num=node_num, channel_index=matches[0]), "verified"


def direct_rf_problem(
    packet: Mapping[str, Any], radio: LongFastRadio, *, now: float, connected_at: float
) -> str | None:
    """Say why a packet does not prove a neighbor was just heard directly, or ``None``."""

    return (
        _origin_problem(packet, radio)
        or _path_problem(packet)
        or receive_time_problem(packet, now=now, connected_at=connected_at)
    )


def _origin_problem(packet: Mapping[str, Any], radio: LongFastRadio) -> str | None:
    if packet.get("to") != _BROADCAST_NODE_NUM:
        return "not_broadcast"
    if not _is_node_num(packet.get("from")) or not _positive_int(packet.get("id")):
        return "unidentified"
    # An undecoded packet carries a channel hash where the index would be.
    if not isinstance(packet.get("decoded"), Mapping) or packet.get("pkiEncrypted"):
        return "undecoded"
    if packet.get("channel", 0) != radio.channel_index:
        return "other_channel"
    return None


def _path_problem(packet: Mapping[str, Any]) -> str | None:
    """Require positive evidence of one direct LoRa hop; absence is never proof."""

    mechanism = packet.get("transportMechanism")
    rssi = packet.get("rxRssi")
    if packet.get("viaMqtt") or (
        mechanism is not None and not str(mechanism).startswith("TRANSPORT_LORA")
    ):
        return "not_rf"
    # Firmware clears the signal report on packets that arrived over the network.
    if type(rssi) is not int or rssi >= 0:
        return "not_rf"

    # Protobuf omits zero, and older senders leave hop_start unset.
    hop_start, hop_limit = packet.get("hopStart"), packet.get("hopLimit", 0)
    if not _positive_int(hop_start) or type(hop_limit) is not int or hop_limit > hop_start:
        return "hops_unknown"
    if hop_limit != hop_start:
        return "relayed"
    # Some relays repeat a packet without spending a hop, but they sign it with
    # the last byte of their own node number (0xFF stands in for a zero byte).
    relay = packet.get("relayNode")
    if relay is not None and relay != ((packet["from"] & 0xFF) or 0xFF):
        return "relayed"
    return "stale" if "delayed" in packet else None


def receive_time_problem(
    packet: Mapping[str, Any], *, now: float, connected_at: float
) -> str | None:
    """Reject packets the radio held for us, and those it could not timestamp."""

    received = packet.get("rxTime")
    if not _positive_int(received):
        return "receive_time_unknown"
    if received < int(connected_at) or abs(now - received) > MAX_PACKET_AGE_SECONDS:
        return "stale"
    return None


def channel_load(packet: Mapping[str, Any]) -> tuple[float, float | None] | None:
    """Return (channel utilization, transmit air time) percentages the radio reported."""

    decoded = packet.get("decoded")
    telemetry = decoded.get("telemetry") if isinstance(decoded, Mapping) else None
    if not isinstance(telemetry, Mapping):
        return None
    for group in ("deviceMetrics", "localStats"):
        metrics = telemetry.get(group)
        if isinstance(metrics, Mapping):
            utilization = _percent(metrics.get("channelUtilization"))
            if utilization is not None:
                return utilization, _percent(metrics.get("airUtilTx"))
    return None


def advertised_name(packet: Mapping[str, Any], client: Any) -> str | None:
    """Return a printable label for the sender. It is never used as an identity."""

    decoded = packet.get("decoded")
    user = decoded.get("user") if isinstance(decoded, Mapping) else None
    if not isinstance(user, Mapping):
        known = (getattr(client, "nodesByNum", None) or {}).get(packet.get("from"))
        user = known.get("user") if isinstance(known, Mapping) else None
        # The SDK invents a name for nodes that have not introduced themselves.
        if not isinstance(user, Mapping) or user.get("hwModel") == "UNSET":
            return None
    return plain_name(user.get("longName")) or plain_name(user.get("shortName"))


def plain_name(value: Any) -> str | None:
    """Reduce untrusted text to a short run of letters, digits, spaces and ``-_'``."""

    if not isinstance(value, str):
        return None
    text = unicodedata.normalize("NFKC", value[:200])
    kept = "".join(ch if ch.isalnum() or ch in "-_'" else " " for ch in text)
    name = " ".join(kept.split())
    name = name.encode("utf-8")[:_MAX_NAME_BYTES].decode("utf-8", errors="ignore").strip()
    return name if any(ch.isalnum() for ch in name) else None


def _is_node_num(value: Any) -> bool:
    return type(value) is int and 0 < value < _BROADCAST_NODE_NUM


def _positive_int(value: Any) -> bool:
    return type(value) is int and value > 0


def _percent(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value) if math.isfinite(value) and value >= 0 else None
