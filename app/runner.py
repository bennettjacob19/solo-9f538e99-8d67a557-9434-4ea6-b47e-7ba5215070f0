"""End-to-end test orchestration.

Wires sender -> fault-injecting proxy -> receiver over real UDP sockets,
runs the timed scenario, and streams structured events to the caller. Only
the proxy ever sees the fault configuration.

The run does not end on a fixed timer. Once both groups are delivered the
receiver sends one closing control packet on the feedback path; the sender
handles any NACK still in flight before it releases the closing control
packet on the media path; the proxy delays both until its delayed-forward
queues are empty; and the receiver ends the run when the closing media packet
arrives. A deadline-derived upper bound remains only as a safety net for a
receiver that never delivers at all.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator

from .config import GROUP_SIZE, NUM_GROUPS, TestRequest
from .ports import free_port
from .proxy import FaultRule, start_proxy
from .receiver import start_receiver
from .rtp import seq_add
from .sender import SSRC, start_sender

HOST = "127.0.0.1"
# Safety net: wait this much beyond the modelled worst case before giving up
# on a receiver that never reported both groups delivered.
HARD_STOP_SLACK_S = 1.0
# Poll interval used after both groups are delivered so the drained flag is
# noticed promptly even when no further event is emitted.
DRAINED_POLL_S = 0.005


def _sse(payload: dict) -> str:
    return f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"


async def run_stream(req: TestRequest) -> AsyncIterator[str]:
    loop = asyncio.get_running_loop()
    t0 = loop.time() + 0.15  # give sockets and endpoint setup breathing room

    # Port layout (all ephemeral, all real UDP):
    #   sender.media -> proxy.media_in  -> proxy.media_out -> receiver.media
    #   receiver.fb  -> proxy.fb_in     -> proxy.fb_out    -> sender.fb
    receiver_media_port = free_port(HOST)
    proxy_media_port = free_port(HOST)
    proxy_fb_port = free_port(HOST)
    sender_fb_port = free_port(HOST)

    events: asyncio.Queue[dict] = asyncio.Queue()

    def emit(event: dict) -> None:
        events.put_nowait(event)

    payloads = [
        f"G{g}-P{i}".encode()
        for g in range(NUM_GROUPS)
        for i in range(GROUP_SIZE)
    ]
    faults = {
        seq_add(req.start_seq, idx): FaultRule(
            drop=f.drop, delay_ms=f.delay_ms
        )
        for idx, f in enumerate(req.faults)
    }

    # Receiver first (the proxy needs its address), then proxy, then sender.
    receiver = await start_receiver(
        mode=req.repair_mode,
        host=HOST,
        media_port=receiver_media_port,
        base_seq=req.start_seq,
        num_groups=NUM_GROUPS,
        t0=t0,
        interval_s=req.original_interval_ms / 1000.0,
        deadline_s=req.group_deadline_ms / 1000.0,
        last_detect_s=req.last_packet_detect_ms / 1000.0,
        ssrc=SSRC,
        proxy_feedback_addr=(HOST, proxy_fb_port),
        emit=emit,
    )

    proxy = await start_proxy(
        host=HOST,
        media_listen_port=proxy_media_port,
        feedback_listen_port=proxy_fb_port,
        receiver_media_addr=(HOST, receiver_media_port),
        sender_feedback_addr=(HOST, sender_fb_port),
        faults=faults,
        repair_delay_ms=req.repair_one_way_ms,
        feedback_delay_ms=req.feedback_one_way_ms,
    )

    sender = await start_sender(
        mode=req.repair_mode,
        host=HOST,
        feedback_port=sender_fb_port,
        proxy_media_addr=(HOST, proxy_media_port),
        base_seq=req.start_seq,
        interval_s=req.original_interval_ms / 1000.0,
        t0=t0,
        payloads=payloads,
        emit=emit,
    )

    max_fault_delay_ms = max((f.delay_ms for f in req.faults), default=0)
    last_group_start_ms = (
        (NUM_GROUPS - 1) * GROUP_SIZE * req.original_interval_ms
    )
    # Modelled worst case: last group's deadline plus the largest one-way
    # delay any path can add, plus one feedback+repair round trip.
    relay_delay_ms = max(req.feedback_one_way_ms, req.repair_one_way_ms)
    hard_stop_at = (
        t0
        + (
            last_group_start_ms
            + req.group_deadline_ms
            + max_fault_delay_ms
            + 2 * relay_delay_ms
            + 120
            + HARD_STOP_SLACK_S * 1000
        )
        / 1000.0
    )

    config_event = {
        "type": "run_started",
        "start_seq": req.start_seq,
        "repair_mode": req.repair_mode,
        "num_groups": NUM_GROUPS,
        "group_size": GROUP_SIZE,
        "original_interval_ms": req.original_interval_ms,
        "feedback_one_way_ms": req.feedback_one_way_ms,
        "repair_one_way_ms": req.repair_one_way_ms,
        "group_deadline_ms": req.group_deadline_ms,
        "faults": [f.model_dump() for f in req.faults],
        "ports": {
            "proxy_media": proxy_media_port,
            "proxy_feedback": proxy_fb_port,
            "receiver_media": receiver_media_port,
            "sender_feedback": sender_fb_port,
        },
    }
    yield _sse(config_event)

    sender_task = asyncio.create_task(sender.run())
    receiver_task = asyncio.create_task(receiver.run())

    delivered_groups: set[int] = set()

    async def next_event(timeout: float) -> dict | None:
        try:
            return await asyncio.wait_for(events.get(), timeout=timeout)
        except asyncio.TimeoutError:
            return None

    drained = False
    try:
        while True:
            remaining = hard_stop_at - loop.time()
            if remaining <= 0:
                break
            both_delivered = len(delivered_groups) == NUM_GROUPS
            # Before both groups are delivered, wait for the next event;
            # afterwards poll so the drained flag is noticed promptly even
            # when nothing further is emitted.
            event = await next_event(
                min(remaining, DRAINED_POLL_S) if both_delivered else remaining
            )
            if event is not None:
                if event.get("type") == "group_delivered":
                    delivered_groups.add(event["group"])
                yield _sse(event)
            if both_delivered and receiver.drained.is_set():
                drained = True
                break
        # Collect anything emitted right behind the closing packet before the
        # stream is torn down.
        while not events.empty():
            event = events.get_nowait()
            if event.get("type") == "group_delivered":
                delivered_groups.add(event["group"])
            yield _sse(event)
    finally:
        sender.request_stop()
        receiver.request_stop()
        for t in (sender_task, receiver_task):
            t.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await t
        with contextlib.suppress(OSError):
            await sender.aclose()
        with contextlib.suppress(OSError):
            await receiver.aclose()
        await proxy.aclose()

    summary = {
        "type": "run_finished",
        "ended_by": "drained" if drained else "deadline",
        "sender": {
            "original_packets_sent": sender.stats.original_packets_sent,
            "repair_packets_sent": sender.stats.repair_packets_sent,
            "nacks_received": sender.stats.nacks_received,
            "nacks_ignored_budget": sender.stats.nacks_ignored_budget,
            "nacks_ignored_unknown": sender.stats.nacks_ignored_unknown,
        },
        "receiver": receiver.stats.__dict__,
        "proxy": proxy.stats.__dict__,
        "feedback_packets_sent": receiver.stats.nacks_sent,
        "repair_packets_sent_actual": sender.stats.repair_packets_sent,
        "closing_control_packets_sent": {
            "media": sender.stats.closing_control_packets_sent,
            "feedback": receiver.stats.closing_control_packets_sent,
            "total": (
                sender.stats.closing_control_packets_sent
                + receiver.stats.closing_control_packets_sent
            ),
        },
    }
    yield _sse(summary)
    yield _sse({"type": "stream_end"})
