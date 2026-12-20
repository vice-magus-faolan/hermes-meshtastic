"""Exercise the gateway's durable final-reply ledger with the native Meshtastic adapter.

``_send_with_retry`` is only the inline half of final delivery. Hermes records each
final reply before sending it and later redelivers rows that did not succeed, with a
"may be a duplicate" marker. These tests drive that real bracket and the shared
redelivery path over the offline SDK, and compare what the radio accepted.
"""

import asyncio
import time
from functools import partial
from threading import Event

import pytest
from gateway.config import Platform, load_gateway_config
from gateway.delivery_ledger import (
    RECONNECTED_MARKER,
    RECOVERED_MARKER,
    compute_obligation_id,
    pending_retries,
    sweep_failed_for_runtime,
)
from gateway.run import GatewayRunner

from tests.test_meshtastic_native_routing import _PEER_ID, _offline_client

_OTHER_PEER_ID = "!12345672"
TAIL = "B" * 22


def _platform():
    # Platform("meshtastic") exists only once discovery registered the plugin.
    return Platform("meshtastic")


def _chunks(fault, destination=_PEER_ID):
    head = f"{fault}:".ljust(200, "A")
    return [(head, destination, 0), (TAIL, destination, 0)]


class _Radio:
    """Inert SDK send sink that records every submission and what it accepted."""

    def __init__(self, fault):
        self.fault, self.attempted, self.accepted = fault, [], []
        self.release, self.settled = Event(), Event()

    def send(self, text, *, destinationId, channelIndex):
        attempt = (text, destinationId, channelIndex)
        self.attempted.append(attempt)
        if self.fault == "partial-reset" and len(self.attempted) == 2:
            raise ConnectionResetError("offline reset")
        if self.fault == "late-timeout" and len(self.attempted) == 1:
            # The SDK accepts the packet only after the adapter's send deadline.
            if not self.release.wait(3):
                raise RuntimeError("test did not release the send worker")
            self.accepted.append(attempt)
            self.settled.set()
        else:
            self.accepted.append(attempt)
        return {"id": len(self.attempted)}


class _Link:
    """Refuse the link before any SDK call while ``down``; nothing is submitted."""

    def __init__(self, transport, monkeypatch, *, refusals):
        self.refusals, self._ensure = refusals, transport.ensure_connected
        monkeypatch.setattr(transport, "ensure_connected", self.acquire)

    async def acquire(self):
        if self.refusals:
            self.refusals -= 1
            return False
        return await self._ensure()


async def _redeliver_due(adapter):
    """Claim this process's due rows once their backoff has passed and redeliver them."""
    platform = _platform()
    early = await asyncio.to_thread(sweep_failed_for_runtime, platform.value)
    assert early == [], "a failed reply must wait out the ledger backoff"
    claimed = await asyncio.to_thread(
        sweep_failed_for_runtime, platform.value, time.time() + 3600
    )
    runner = GatewayRunner(config=load_gateway_config())
    runner.adapters[platform] = adapter
    return claimed, await runner._redeliver_claimed_obligations(claimed)


def _owned_retry_due():
    return [row for row in pending_retries() if row["platform"] == "meshtastic"]


@pytest.mark.parametrize(
    "fault", ["none", "not-attempted", "link-down", "partial-reset", "late-timeout"]
)
def test_final_reply_ledger_never_replays(native_adapter, tmp_path, monkeypatch, fault):
    radio, chunks = _Radio(fault), _chunks(fault)
    reply = "".join(text for text, *_ in chunks)

    async def exercise():
        client = _offline_client()
        adapter, transport = native_adapter(
            lambda *_: client, text_chunk_bytes=200, chunk_delay_seconds=0.01
        )
        monkeypatch.setattr(client, "sendText", radio.send)
        monkeypatch.setattr(
            adapter, "_send_with_retry", partial(adapter._send_with_retry, base_delay=0.01)
        )
        if fault == "late-timeout":
            transport._send_timeout_seconds = 0.05
        # One ledger store per case, so no row from another case can be claimed.
        # Switched only after PM-backed adapter creation, which reads the home.
        monkeypatch.setenv("HERMES_HOME", str(tmp_path / "hermes"))
        assert await adapter.connect()
        # not-attempted: one refusal, the inline retry then sends. link-down:
        # every inline attempt is refused, so only the ledger can deliver it.
        link = _Link(transport, monkeypatch, refusals={"not-attempted": 1, "link-down": 3}.get(fault, 0))
        event = adapter.build_inbound_event(
            {"sender_node_id": _PEER_ID, "text": f"ledger {fault}", "id": f"ledger-{fault}"}
        )
        session_key = f"meshtastic-ledger-test:{fault}"
        oid = compute_obligation_id(session_key, str(event.message_id), reply)
        try:
            result, used = await adapter.send_final_ledgered(
                event, session_key, reply, {}, reply_to=None
            )
            assert used is adapter and link.refusals == 0
            if fault == "late-timeout":
                assert not radio.settled.is_set()
                radio.release.set()
                assert await asyncio.to_thread(radio.settled.wait, 2)
            await settle(adapter, result, oid)
        finally:
            radio.release.set()
            await adapter.disconnect()

    async def settle(adapter, result, oid):
        if fault in {"none", "not-attempted"}:
            assert result.success is True
            assert radio.attempted == radio.accepted == chunks
            assert _owned_retry_due() == []
            return
        assert result.success is False
        if fault == "link-down":
            # Proven unsent: the ledger owns a retry, and it delivers once,
            # exactly the original reply without a may-be-duplicate marker.
            assert result.retryable is True and radio.attempted == []
            claimed, redelivered = await _redeliver_due(adapter)
            assert [row["obligation_id"] for row in claimed] == [oid]
            assert claimed[0]["needs_marker"] is True
            assert redelivered == 1
            assert radio.attempted == radio.accepted == chunks
            assert _owned_retry_due() == []
            return
        # The radio may already show some or all of this reply. The adapter
        # reports that honestly and recovery must not submit anything again.
        assert result.retryable is False
        assert result.raw_response["outcome"] == "indeterminate"
        assert result.raw_response["sent_chunks"] == int(fault == "partial-reset")
        assert radio.attempted == (chunks if fault == "partial-reset" else chunks[:1])
        assert radio.accepted == chunks[:1]
        attempted, accepted = list(radio.attempted), list(radio.accepted)
        claimed, redelivered = await _redeliver_due(adapter)
        assert [row["obligation_id"] for row in claimed] == [oid]
        assert redelivered == 0
        # A warning prefix does not make a resend safe: nothing reached the SDK.
        assert radio.attempted == attempted and radio.accepted == accepted
        # Still owed and truthfully failed, not settled as delivered.
        assert len(_owned_retry_due()) == 1

    asyncio.run(exercise())


def test_recovered_reply_is_sent_only_for_its_own_unsent_destination(native_adapter):
    radio = _Radio("none")
    chunks = _chunks("destination")
    reply = "".join(text for text, *_ in chunks)

    async def exercise():
        client = _offline_client()
        adapter, transport = native_adapter(
            lambda *_: client, text_chunk_bytes=200, chunk_delay_seconds=0.01
        )
        client.sendText = radio.send
        assert await adapter.connect()
        refused = {"error": None}
        try:
            link_down = transport.ensure_connected

            async def refuse():
                return False

            transport.ensure_connected = refuse
            unsent = await adapter.send(f"node/{_PEER_ID}", reply)
            assert unsent.success is False and unsent.retryable is True
            transport.ensure_connected = link_down
            assert radio.attempted == []

            # Identical text to another destination was never proven unsent.
            other = await adapter.send(f"node/{_OTHER_PEER_ID}", RECONNECTED_MARKER + reply)
            assert other.success is False and other.retryable is False
            assert other.raw_response["outcome"] == "replay_refused"
            refused["error"] = other.error
            assert radio.attempted == []

            recovered = await adapter.send(f"node/{_PEER_ID}", RECOVERED_MARKER + reply)
            assert recovered.success is True
            assert radio.attempted == radio.accepted == chunks

            # Once on air, no marked copy may follow.
            again = await adapter.send(f"node/{_PEER_ID}", RECONNECTED_MARKER + reply)
            assert again.success is False and again.raw_response["outcome"] == "replay_refused"

            # Ordinary sends are unaffected, including identical content elsewhere.
            plain = await adapter.send(f"node/{_OTHER_PEER_ID}", reply)
            assert plain.success is True
            assert radio.accepted == chunks + _chunks("destination", _OTHER_PEER_ID)
        finally:
            await adapter.disconnect()
        return refused["error"]

    error = asyncio.run(exercise())
    # The refusal must not look like a dead chat, a flood or a reconnect-only error.
    from gateway.dead_targets import classify_dead_error
    from gateway.delivery_ledger import is_flood_error, is_reconnect_only

    assert not classify_dead_error(error)
    assert not is_flood_error(error) and not is_reconnect_only(error)
