"""Exercise the gateway's durable final-reply ledger with the native Meshtastic adapter.

``_send_with_retry`` is only the inline half of final delivery. Hermes records each
final reply before sending it and later redelivers rows that did not succeed, with a
"may be a duplicate" marker. These tests drive that real bracket and the shared
redelivery path over the offline SDK, and compare what the radio accepted.
"""

import asyncio
import time
from functools import partial
from importlib import import_module
from threading import Event

import pytest
from gateway.config import Platform, load_gateway_config
from gateway.delivery_ledger import (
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


class _Finals:
    """Ledgered finals on one connected adapter, recorded against one inert radio."""

    def __init__(self, adapter, transport, monkeypatch, radio, replacements=()):
        self.adapter, self.transport, self.monkeypatch, self.radio = (
            adapter, transport, monkeypatch, radio
        )
        self.replacements = list(replacements)  # Stand-ins for a reconnect's new adapter.
        monkeypatch.setattr(
            adapter, "_send_with_retry", partial(adapter._send_with_retry, base_delay=0.01)
        )

    async def send(self, text, message_id, *, link_down=False, peer=_PEER_ID):
        """Send ``text`` as the stock final answering a new inbound message."""
        if link_down:  # Every inline attempt is refused before the SDK is called.
            _Link(self.transport, self.monkeypatch, refusals=3)
        event = self.adapter.build_inbound_event(
            {"sender_node_id": peer, "text": f"ask {message_id}", "id": message_id}
        )
        result, used = await self.adapter.send_final_ledgered(
            event, f"meshtastic-ledger-test:{message_id}", text, {}, reply_to=None
        )
        assert used is self.adapter
        return result

    def chunks(self, text, destination=_PEER_ID):
        module = import_module(type(self.adapter).__module__)
        pieces = module._chunk_text(module._coerce_plain_text(text), 200)
        return [(piece, destination, 0) for piece in pieces]


def _finals_case(native_adapter, tmp_path, monkeypatch, fault="none", adapters=1):
    radio, built = _Radio(fault), []
    for _ in range(adapters):
        client = _offline_client()
        monkeypatch.setattr(client, "sendText", radio.send)
        built.append(
            native_adapter(lambda *_, c=client: c, text_chunk_bytes=200, chunk_delay_seconds=0.01)
        )
    # One ledger store per case; switched only after PM-backed adapter creation.
    monkeypatch.setenv("HERMES_HOME", str(tmp_path / "hermes"))
    (adapter, transport), *others = built
    return _Finals(adapter, transport, monkeypatch, radio, [extra for extra, _ in others])


def _reply(tag):
    return "".join(text for text, *_ in _chunks(tag))


@pytest.mark.parametrize("unsent_twin", [False, True], ids=["alone", "beside-unsent-twin"])
def test_fresh_final_with_literal_marker_text_arrives_intact(
    native_adapter, tmp_path, monkeypatch, unsent_twin
):
    """A reply that merely starts with marker text is not a recovery and spends no proof."""
    finals = _finals_case(native_adapter, tmp_path, monkeypatch)
    reply = _reply("twin")
    literal = RECOVERED_MARKER + reply

    async def exercise():
        assert await finals.adapter.connect()
        try:
            if unsent_twin:
                assert (await finals.send(reply, "twin", link_down=True)).retryable is True
            assert (await finals.send(literal, "literal")).success is True
            assert finals.radio.accepted == finals.chunks(literal)
            claimed, redelivered = await _redeliver_due(finals.adapter)
            # Only the genuinely unsent twin is owed, and it is still delivered once.
            assert len(claimed) == redelivered == int(unsent_twin)
            expected = finals.chunks(literal) + finals.chunks(reply) * unsent_twin
            assert finals.radio.attempted == finals.radio.accepted == expected
            assert _owned_retry_due() == []
        finally:
            await finals.adapter.disconnect()

    asyncio.run(exercise())


# Two ledgered finals with byte-identical text to one peer, in order: proven
# unsent (link down), sent, or partially on air (the second SDK submission
# resets). Recovery owes exactly one copy per proven-unsent final.
_IDENTICAL = {
    "unsent+unsent": ("link-down", "link-down"),
    "unsent+sent": ("link-down", "sent"),
    "partial+unsent": ("partial", "link-down"),
    "unsent+partial": ("link-down", "partial"),
}


@pytest.mark.parametrize("case", list(_IDENTICAL))
def test_identical_replies_are_recovered_per_obligation(
    native_adapter, tmp_path, monkeypatch, case
):
    outcomes = _IDENTICAL[case]
    fault = "partial-reset" if "partial" in outcomes else "none"
    finals = _finals_case(native_adapter, tmp_path, monkeypatch, fault)
    reply = _reply("same")

    async def exercise():
        assert await finals.adapter.connect()
        try:
            for index, outcome in enumerate(outcomes):
                result = await finals.send(reply, f"same-{index}", link_down=outcome == "link-down")
                assert result.success is (outcome == "sent")
            before = list(finals.radio.accepted)
            claimed, redelivered = await _redeliver_due(finals.adapter)
            assert len(claimed) == len(outcomes) - outcomes.count("sent")
            assert redelivered == outcomes.count("link-down")
            assert finals.radio.accepted == before + finals.chunks(reply) * redelivered
            # A partial final stays truthfully owed; nothing it sent is repeated.
            assert len(_owned_retry_due()) == outcomes.count("partial")
        finally:
            await finals.adapter.disconnect()

    asyncio.run(exercise())


def test_identical_text_to_another_destination_is_not_recovered(
    native_adapter, tmp_path, monkeypatch
):
    finals = _finals_case(native_adapter, tmp_path, monkeypatch, "partial-reset")
    reply = _reply("destination")

    async def exercise():
        assert await finals.adapter.connect()
        try:
            await finals.send(reply, "to-peer", link_down=True)
            await finals.send(reply, "to-other", peer=_OTHER_PEER_ID)  # partially on air
            before = list(finals.radio.accepted)
            claimed, redelivered = await _redeliver_due(finals.adapter)
            assert len(claimed) == 2 and redelivered == 1
            assert finals.radio.accepted == before + finals.chunks(reply)
        finally:
            await finals.adapter.disconnect()

    asyncio.run(exercise())


@pytest.mark.parametrize("fault", ["link-down", "partial-reset"])
@pytest.mark.parametrize("successor", ["replacement-adapter", "restart"])
def test_recovery_after_the_sending_adapter_is_gone(
    native_adapter, tmp_path, monkeypatch, fault, successor
):
    finals = _finals_case(native_adapter, tmp_path, monkeypatch, fault, adapters=2)
    reply = _reply(fault)
    expected = int(fault == "link-down" and successor == "replacement-adapter")

    async def exercise():
        assert await finals.adapter.connect()
        await finals.send(reply, "gone", link_down=fault == "link-down")
        await finals.adapter.disconnect()
        if successor == "restart":  # A new process remembers nothing this one proved.
            module = import_module(type(finals.adapter).__module__)
            monkeypatch.setattr(module, "_KNOWN_UNSENT", module._KnownUnsentReplies())
        (replacement,) = finals.replacements
        assert await replacement.connect()
        try:
            before = list(finals.radio.attempted)
            _, redelivered = await _redeliver_due(replacement)
            assert redelivered == expected
            assert finals.radio.attempted == before + finals.chunks(reply) * expected
            assert len(_owned_retry_due()) == 1 - expected
        finally:
            await replacement.disconnect()

    asyncio.run(exercise())


def test_direct_send_of_marker_text_matches_a_stock_redelivery(
    native_adapter, tmp_path, monkeypatch
):
    """Residual: stock gives send() no provenance, so a direct marked send is refused.

    The gateway's redelivery call and a direct caller's call are argument for
    argument identical. Only a final the adapter itself proved unsent is resent.
    """
    finals = _finals_case(native_adapter, tmp_path, monkeypatch, "partial-reset")
    reply = _reply("direct")
    calls = []

    async def exercise():
        assert await finals.adapter.connect()
        try:
            await finals.send(reply, "direct")  # partially on air
            send = finals.adapter.send

            async def spy(*args, **kwargs):
                calls.append((args, kwargs))
                return await send(*args, **kwargs)

            monkeypatch.setattr(finals.adapter, "send", spy)
            claimed, redelivered = await _redeliver_due(finals.adapter)
            assert len(claimed) == 1 and redelivered == 0
            marker = claimed[0].get("marker", RECOVERED_MARKER)
            direct = {"chat_id": f"node/{_PEER_ID}", "content": marker + reply, "metadata": None}
            assert calls == [((), direct)]
            attempted = list(finals.radio.attempted)
            refused = await send(**direct)
            assert refused.success is False and refused.retryable is False
            assert refused.raw_response["outcome"] == "replay_refused"
            assert finals.radio.attempted == attempted
            return refused.error
        finally:
            await finals.adapter.disconnect()

    error = asyncio.run(exercise())
    # The refusal must not look like a dead chat, a flood or a reconnect-only error.
    from gateway.dead_targets import classify_dead_error
    from gateway.delivery_ledger import is_flood_error, is_reconnect_only

    assert not classify_dead_error(error)
    assert not is_flood_error(error) and not is_reconnect_only(error)
