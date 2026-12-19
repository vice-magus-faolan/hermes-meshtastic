"""Exercise the gateway's durable final-reply ledger with the native Meshtastic adapter.

``_send_with_retry`` is only the inline half of final delivery. Hermes records each
final reply before sending it and later redelivers rows that did not succeed. These
tests drive that real bracket and the shared redelivery path over the offline SDK.
"""

import asyncio
import time
from threading import Event

import pytest

from tests.test_meshtastic_native_routing import _PEER_ID, _offline_client

ledger = pytest.importorskip(
    "gateway.platforms.base_delivery_ledger",
    reason="this Hermes release has no durable final-reply ledger",
)
from gateway.config import Platform, load_gateway_config  # noqa: E402
from gateway.delivery_ledger import (  # noqa: E402
    RECONNECTED_MARKER,
    compute_obligation_id,
    pending_retries,
    sweep_failed_for_runtime,
)
from gateway.run import GatewayRunner  # noqa: E402

HEAD, TAIL = "A" * 200, "B" * 22
CHUNKS = [(HEAD, _PEER_ID, 0), (TAIL, _PEER_ID, 0)]
PLATFORM = Platform("meshtastic")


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


def _refuse_first_link(transport, monkeypatch):
    """Fail before any SDK call once; the inline retry can then send safely."""
    ensure_connected, checks = transport.ensure_connected, []

    async def acquire_link():
        checks.append(None)
        return len(checks) > 1 and await ensure_connected()

    monkeypatch.setattr(transport, "ensure_connected", acquire_link)


def _ledger_row(adapter, fault):
    event = adapter.build_inbound_event(
        {"sender_node_id": _PEER_ID, "text": f"ledger {fault}", "id": f"ledger-{fault}"}
    )
    session_key = f"meshtastic-ledger-test:{fault}"
    oid = compute_obligation_id(session_key, str(event.message_id), HEAD + TAIL)
    return event, session_key, oid


def _owned_retry_due(oid_platform="meshtastic"):
    return [row for row in pending_retries() if row["platform"] == oid_platform]


async def _redeliver_due(adapter, oid):
    """Claim the row once its backoff has passed and hand it to the shared redelivery."""
    early = await asyncio.to_thread(sweep_failed_for_runtime, PLATFORM.value)
    assert early == [], "a failed reply must wait out the ledger backoff"
    claimed = await asyncio.to_thread(
        sweep_failed_for_runtime, PLATFORM.value, time.time() + 3600
    )
    assert [row["obligation_id"] for row in claimed] == [oid]
    runner = GatewayRunner(config=load_gateway_config())
    runner.adapters[PLATFORM] = adapter
    assert await runner._redeliver_claimed_obligations(claimed) == 1


@pytest.mark.parametrize("fault", ["none", "not-attempted", "partial-reset", "late-timeout"])
def test_final_reply_ledger_never_replays_silently(native_adapter, monkeypatch, fault):
    radio = _Radio(fault)

    async def exercise():
        client = _offline_client()
        adapter, transport = native_adapter(
            lambda *_: client, text_chunk_bytes=200, chunk_delay_seconds=0.01
        )
        monkeypatch.setattr(client, "sendText", radio.send)
        if fault == "late-timeout":
            transport._send_timeout_seconds = 0.05
        assert await adapter.connect()
        if fault == "not-attempted":
            _refuse_first_link(transport, monkeypatch)
        event, session_key, oid = _ledger_row(adapter, fault)
        try:
            result, used = await adapter.send_final_ledgered(
                event, session_key, HEAD + TAIL, {}, reply_to=None
            )
            assert used is adapter
            if fault == "late-timeout":
                assert not radio.settled.is_set()
                radio.release.set()
                assert await asyncio.to_thread(radio.settled.wait, 2)
            return result, oid, adapter
        except BaseException:
            radio.release.set()
            await adapter.disconnect()
            raise

    async def settle(result, oid, adapter):
        try:
            if fault in {"none", "not-attempted"}:
                # A proven pre-send failure is retried inline; the row is then settled.
                assert result.success is True
                assert radio.attempted == radio.accepted == CHUNKS
                assert _owned_retry_due() == []
                return
            # The radio may already show some or all of this reply. The adapter
            # reports that honestly and never resubmits inside the send.
            assert result.success is False and result.retryable is False
            assert result.raw_response["outcome"] == "indeterminate"
            delivered = 1 if fault == "partial-reset" else 0
            assert result.raw_response["sent_chunks"] == delivered
            assert radio.attempted == (CHUNKS if fault == "partial-reset" else CHUNKS[:1])
            assert radio.accepted == CHUNKS[:1]
            assert len(_owned_retry_due()) == 1
            attempted_before, accepted_before = list(radio.attempted), list(radio.accepted)
            await _redeliver_due(adapter, oid)
            # Acceptance: no replay after accepted chunks or an uncertain
            # submission. A duplicate-warning prefix does not make a resend safe,
            # so compare accepted radio content, including re-chunked text.
            resent = "".join(text for text, *_ in radio.accepted[len(accepted_before):])
            observed = {
                "attempted_before": len(attempted_before),
                "attempted_after": len(radio.attempted),
                "marked": resent.startswith(RECONNECTED_MARKER.strip()[:20]),
            }
            assert radio.attempted[: len(attempted_before)] == attempted_before
            for text, *_ in accepted_before:
                assert text not in resent, f"accepted content resubmitted by recovery: {observed}"
        finally:
            await adapter.disconnect()

    async def run():
        await settle(*await exercise())

    asyncio.run(run())
