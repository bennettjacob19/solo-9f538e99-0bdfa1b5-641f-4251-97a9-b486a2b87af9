import itertools
import random
import time
from collections import Counter

import pytest

from app.engine import (
    HOP_LIMIT,
    N_SWITCHES,
    SWITCHES,
    Frame,
    RingEngine,
    ValidationError,
    build_sample_engine,
    run_ticks,
)


def build_frame(frame_id: str, source: int, seq: int) -> Frame:
    return Frame(id=frame_id, source=source, seq=seq, body=f"block-{seq}")


def drain(engine: RingEngine, limit: int = 5000) -> list:
    reports = []
    while engine.has_work():
        report = engine.tick()
        reports.append(report)
        assert not report.stalled, report.to_dict()
        if len(reports) >= limit:
            raise AssertionError("did not drain")
    return reports


def shot(engine: RingEngine):
    return tuple(tuple((f.id, f.source, f.hops) for f in q) for q in engine.queues)


def test_builtin_sample_finishes_in_six_ticks():
    engine = build_sample_engine(udp=False)
    reports = []
    for _ in range(8):
        if not engine.has_work():
            break
        reports.append(engine.tick())
    assert engine.tick_no == 6, engine.snapshot()["last_report"]
    assert len(engine.delivered) == 9
    assert not engine.has_work()
    assert [r.tick for r in reports] == [1, 2, 3, 4, 5, 6]
    for report in reports:
        assert report.progressed and not report.stalled
    assert engine.order_violations() == []
    assert len(set(engine.delivered_ids)) == 9


def test_every_frame_takes_exactly_two_hops():
    engine = build_sample_engine(udp=False)
    drain(engine)
    for event in engine.frame_trace():
        if event["kind"] == "hop":
            assert event["hop"] == 1
            assert event["to"] == (event["from"] + 1) % N_SWITCHES
        elif event["kind"] == "deliver":
            assert event["hop"] == HOP_LIMIT
        elif event["kind"] == "admit":
            assert event["hop"] == 0
    delivered_from = {
        e["frame_id"]: e["from"] for e in engine.frame_trace() if e["kind"] == "deliver"
    }
    for frame in engine.delivered:
        assert delivered_from[frame.id] == (frame.source + 1) % N_SWITCHES


def test_three_way_single_slot_drains():
    """Three sources, one slot per egress, three frames each: no cyclic wait."""
    engine = RingEngine([1, 1, 1], udp=False)
    for s in range(N_SWITCHES):
        for k in range(3):
            engine.submit(s, f"single-{s}-{k}")
    reports = drain(engine)
    assert len(reports) == 10
    assert len(engine.delivered) == 9
    assert engine.order_violations() == []
    assert [len(q) for q in engine.queues] == [0, 0, 0]
    for report in reports:
        assert report.progressed and not report.stalled


def test_one_slot_one_frame_each():
    engine = RingEngine([1, 1, 1], udp=False)
    for s in range(N_SWITCHES):
        engine.submit(s, f"one-{s}")
    drain(engine)
    assert len(engine.delivered) == 3
    # delivered in submission order per source trivially
    assert sorted(f.id for f in engine.delivered) == sorted(
        f"sw-{'abc'[s]}#1" for s in range(3)
    )


@pytest.mark.parametrize(
    "caps", list(itertools.product([1, 2, 3, 4], repeat=3))
)
def test_all_capacity_combinations_never_deadlock(caps):
    engine = RingEngine(list(caps), udp=False)
    rnd = random.Random(sum(caps))
    submitted = 0
    for _ in range(12):
        for s in range(N_SWITCHES):
            if rnd.random() < 0.7:
                engine.submit(s, f"cap-{caps}-{submitted}")
                submitted += 1
        report = engine.tick()
        assert not report.stalled, (caps, report.to_dict())
    drain(engine)
    assert len(engine.delivered) == submitted
    assert len(set(engine.delivered_ids)) == submitted
    assert engine.order_violations() == []


def test_delivery_order_matches_submission_order_per_source():
    engine = RingEngine([3, 1, 4], udp=False)
    expected = {}
    for seq in range(12):
        for s in range(N_SWITCHES):
            body = f"src{s}-msg{seq}"
            frame = engine.submit(s, body)
            expected.setdefault(s, []).append(frame.id)
    drain(engine)
    for s in range(N_SWITCHES):
        got = [f.id for f in engine.delivered if f.source == s]
        assert got == expected[s]
    assert engine.order_violations() == []


def test_frames_never_exceed_capacity_or_one_move_per_egress():
    engine = RingEngine([2, 3, 4], udp=False)
    for seq in range(6):
        for s in range(N_SWITCHES):
            engine.submit(s, f"load-{s}-{seq}")
    while engine.has_work():
        before = shot(engine)
        report = engine.tick()
        assert all(
            len(q) <= cap for q, cap in zip(engine.queues, engine.caps)
        ), (engine.snapshot(), report.to_dict())
        moved = 0
        for event in report.events:
            if event.kind in ("hop", "deliver"):
                moved += 1
        assert moved <= N_SWITCHES
        for i in range(N_SWITCHES):
            sends = [
                e
                for e in report.events
                if e.frm == i and e.kind in ("hop", "deliver")
            ]
            assert len(sends) <= 1, report.to_dict()
        # exactly one hop per moving frame per tick
        for event in report.events:
            if event.kind == "hop":
                assert event.hop == 1
            if event.kind == "deliver":
                assert event.hop == 2
        del before


def test_admission_is_fifo_and_only_into_empty_own_queue():
    engine = RingEngine([2, 2, 2], udp=False)
    for k in range(3):
        engine.submit(0, f"fifo-{k}")
    assert [f.seq for f in engine.pending[0]] == [0, 1, 2]
    # Block the first hop so the admitted frame stays in the source queue:
    # fill the next egress and give it a first-hop frame at its head.
    engine.queues[1] = [
        build_frame("block0", 1, 0),
        build_frame("block1", 1, 1),
    ]
    engine.tick()
    assert engine.queues[0][0].seq == 0
    assert engine.queues[0][0].hops == 0
    assert [f.seq for f in engine.pending[0]] == [1, 2]
    # empty-only: the queue is not empty at admission time, so nothing new
    # is admitted on the next tick.
    frame0 = engine.queues[0][0]
    engine.queues[1].pop(0)  # let the blocker's second hop happen
    engine.tick()
    assert [f.seq for f in engine.pending[0]] == [1, 2]
    assert [f.id for f in engine.queues[1]] == [frame0.id]


def test_duplicate_and_bad_input_rejected():
    engine = RingEngine([2, 2, 2], udp=False)
    engine.submit(0, "a", frame_id="dup")
    with pytest.raises(ValidationError):
        engine.submit(0, "b", frame_id="dup")
    with pytest.raises(ValidationError):
        engine.submit(3, "c")
    with pytest.raises(ValidationError):
        engine.submit(0, "")
    with pytest.raises(ValidationError):
        RingEngine([0, 2, 2], udp=False)
    with pytest.raises(ValidationError):
        RingEngine([2, 2, 2, 2], udp=False)


def test_real_udp_round_trip():
    engine = build_sample_engine(udp=True)
    ports = engine.ports
    assert len(set(ports)) == 3
    reports = drain(engine)
    assert engine.tick_no == 6
    assert len(engine.delivered) == 9
    assert all(r.progressed for r in reports)
    engine.close()


def test_udp_uses_real_datagrams(monkeypatch):
    """Every committed hop must have been received from a real UDP socket."""
    import socket as socket_mod

    sender = socket_mod.socket
    sent = []

    class RecordingSocket:
        def __init__(self, *args, **kwargs):
            self._sock = sender(*args, **kwargs)

        def sendto(self, data, addr):
            sent.append((addr, data))
            return self._sock.sendto(data, addr)

        def __getattr__(self, name):
            return getattr(self._sock, name)

    monkeypatch.setattr(socket_mod, "socket", RecordingSocket)
    engine = build_sample_engine(udp=True)
    drain(engine)
    engine.close()
    # 18 real link crossings: 9 frames x 2 hops
    assert len(sent) == 18
    import json

    seen = set()
    for addr, data in sent:
        payload = json.loads(data)
        seen.add((payload["id"], payload["hop"]))
    assert len(seen) == 18
    assert all(addr[0] == "127.0.0.1" for addr, _ in sent)


def test_snapshot_shape():
    engine = build_sample_engine(udp=False)
    engine.tick()
    snap = engine.snapshot()
    assert [q["switch"] for q in snap["queues"]] == list(SWITCHES)
    assert [q["capacity"] for q in snap["queues"]] == [2, 2, 2]
    assert [p["count"] for p in snap["pending"]] == [2, 2, 2]
    assert snap["delivered_count"] == 0
    assert snap["last_report"]["tick"] == 1
    assert snap["last_report"]["reserved"] == [1, 1, 1]
    assert len(snap["history"]) == 1


# ---------------------------------------------------------------------------
# Shared receive window, link time-outs, delayed reads and late-packet retry
# ---------------------------------------------------------------------------


def _head(engine: RingEngine, egress: int) -> Frame:
    return engine.queues[egress][0]


def _find_link(report, frame_id):
    return next(r for r in report.io_links if r.frame_id == frame_id)


def test_timeout_keeps_frame_in_original_queue_and_trace_records_received_hop():
    """Tick 2 of the sample: one egress times out, the other two deliver.

    The single step must not raise, the two received deliveries must commit
    and be traced in the same tick, and the timed-out frame must stay put.
    Ring layout on tick 2: sw-a holds C1 (sends to sw-b), sw-b holds A1
    (sends to sw-c), sw-c holds B1 (sends to sw-a).
    """
    engine = build_sample_engine(udp=True, receive_window=0.15)
    try:
        engine.tick()  # tick 1: three first hops, all received
        assert [len(q) for q in engine.queues] == [1, 1, 1]

        # Delay receiver sw-b: the datagram leaving sw-a (frame C1) times out.
        engine.set_delay_egresses([1])
        report = engine.tick()  # tick 2

        # the other two deliveries still happened in this tick
        delivered_ids = {e.frame_id for e in report.events if e.kind == "deliver"}
        assert delivered_ids == {"A1", "B1"}
        assert sorted(engine.delivered_ids) == ["A1", "B1"]

        # the timed-out frame is still the head of its original queue, hop 1
        assert _head(engine, 0).id == "C1"
        assert _head(engine, 0).hops == 1
        link = _find_link(report, "C1")
        assert link.timed_out is True
        assert link.attempted is True
        assert link.rx_ts is None

        # trace only contains real receipts; no event for the timed-out hop
        trace_ids = [e["frame_id"] for e in engine.frame_trace() if e["kind"] == "deliver"]
        assert trace_ids == ["A1", "B1"]

        # the run is not dead: it can continue from the existing queues
        engine.clear_delay_egresses()
        while engine.has_work():
            r = engine.tick()
            assert not r.stalled
        assert len(engine.delivered) == 9
        assert engine.order_violations() == []
        # C1 was delivered exactly once despite the earlier time-out
        c_deliveries = [
            e for e in engine.frame_trace()
            if e["kind"] == "deliver" and e["frame_id"] == "C1"
        ]
        assert len(c_deliveries) == 1
    finally:
        engine.close()


def test_two_timeouts_one_receipt_in_same_tick_commits_only_receipt():
    """Two delayed receivers: two links time out, the third still delivers.

    This is the reported bug shape (a frame is delivered in the tick while
    another egress times out): the step must not raise, the receipt must be
    committed and traced in this same tick, and only the timed-out frames
    stay put.  Delaying receivers sw-b and sw-c blocks the links leaving
    sw-a and sw-b (frames C1 and A1).
    """
    engine = build_sample_engine(udp=True, receive_window=0.12)
    try:
        engine.tick()
        engine.set_delay_egresses([1, 2])  # receivers of sw-a and sw-b
        report = engine.tick()
        assert report.progressed is True
        assert report.timeout_blocked is False
        assert report.stalled is False
        assert set(report.timeouts) == {"A1", "C1"}
        # only the healthy link (receiver sw-a) delivered, in this same tick
        delivered_ids = {e.frame_id for e in report.events if e.kind == "deliver"}
        assert delivered_ids == {"B1"}
        assert sorted(engine.delivered_ids) == ["B1"]
        # timed-out frames are unchanged at the heads of their original queues
        assert _head(engine, 0).id == "C1" and _head(engine, 0).hops == 1
        assert _head(engine, 1).id == "A1" and _head(engine, 1).hops == 1

        # retry: clear faults, the late old datagrams must be rejected and
        # fresh ones accepted
        engine.clear_delay_egresses()
        retry = engine.tick()
        assert retry.progressed is True
        assert len(engine.delivered) == 3
        # stale datagrams from the failed tick were drained, never matched
        stale_total = sum(r.stale_drained for r in retry.io_links)
        assert stale_total >= 2
        for r in retry.io_links:
            if not r.timed_out:
                assert r.attempt == f"{retry.tick}:{r.egress}"
    finally:
        engine.close()


def test_zero_receipt_tick_is_timeout_blocked_not_error():
    """Every receiver delayed: the whole tick has time-outs and no receipt.

    Single step returns a ``timeout_blocked`` report instead of raising, and
    the next tick resumes from the unchanged queues.
    """
    engine = build_sample_engine(udp=True, receive_window=0.12)
    try:
        engine.tick()
        # all three receivers skip their reads -> zero receipts this tick
        engine.set_delay_egresses([0, 1])
        # the third fault is armed directly because the public API limits the
        # web selector to two egresses; internally a fully blocked tick is
        # still well defined.
        engine.delay_egresses.add(2)
        report = engine.tick()
        assert report.progressed is False
        assert report.timeout_blocked is True
        assert report.stalled is False
        assert set(report.timeouts) == {"A1", "B1", "C1"}
        # nothing moved: queues identical to after tick 1
        assert [len(q) for q in engine.queues] == [1, 1, 1]
        assert [f.id for q in engine.queues for f in q] == ["C1", "A1", "B1"]
        for link in report.io_links:
            assert link.timed_out is True
            assert link.rx_ts is None

        # retry from the existing queues: late packets drained as stale,
        # fresh datagrams accepted and all three frames delivered once
        engine.clear_delay_egresses()
        retry = engine.tick()
        assert retry.progressed is True
        assert not retry.timeout_blocked
        assert len(engine.delivered) == 3
        assert sum(r.stale_drained for r in retry.io_links) >= 3
    finally:
        engine.close()


def test_late_packet_never_counts_as_retry_receipt():
    """A delayed datagram sits in the receiver buffer; on retry it is stale.

    The attempt token on the fresh datagram differs, so the late packet is
    counted as stale and the frame is committed exactly once on the retry.
    Receiver sw-c blocks the link leaving sw-b, which carries frame A1.
    """
    engine = build_sample_engine(udp=True, receive_window=0.12)
    try:
        engine.tick()
        engine.set_delay_egresses([2])  # sw-c receives sw-b's hop (frame A1)
        failed = engine.tick()
        a1_failed = _find_link(failed, "A1")
        assert a1_failed.timed_out is True
        # fault remains armed because the delayed datagram was never read
        assert 2 in engine.delay_egresses

        engine.clear_delay_egresses()
        retry = engine.tick()
        a1_retry = _find_link(retry, "A1")
        assert a1_retry.timed_out is False
        assert a1_retry.attempt == f"{retry.tick}:1"
        # the previous attempt's datagram was drained as a late packet
        assert a1_retry.stale_drained >= 1
        # A1 delivered once, in the retry tick
        a1_events = [
            e for e in engine.frame_trace()
            if e["frame_id"] == "A1" and e["kind"] == "deliver"
        ]
        assert len(a1_events) == 1
        assert a1_events[0]["tick"] == retry.tick
    finally:
        engine.close()


def test_shared_window_runs_about_one_window_not_serial_timeouts():
    """Two time-outs in one tick must cost ~one window, not two windows."""
    engine = build_sample_engine(udp=True, receive_window=0.15)
    try:
        engine.tick()
        engine.set_delay_egresses([1, 2])  # two receivers delayed
        start = time.monotonic()
        report = engine.tick()
        elapsed = time.monotonic() - start
        # one healthy link still delivers, so the run is not fully blocked,
        # but two links did time out inside the single shared window
        assert {"A1", "C1"} <= set(report.timeouts)
        # two serial 200ms-style time-outs would take ~0.30s; the shared
        # window must keep it close to a single window (with slack for CI).
        assert elapsed < 0.27, elapsed
        assert report.window_seconds <= elapsed + 0.05
    finally:
        engine.close()


def test_received_hop_updates_queue_and_trace_once_in_same_tick():
    """Every received hop mutates the queue/delivery list and adds one event."""
    engine = build_sample_engine(udp=True, receive_window=0.15)
    try:
        engine.tick()
        engine.set_delay_egresses([1])  # only sw-a's delivery (C1) times out
        report = engine.tick()
        hops = [e for e in report.events if e.kind == "deliver"]
        assert len(hops) == 2
        # each delivered frame left its source queue in this same tick
        assert all(
            f.id not in {x.id for q in engine.queues for x in q}
            for f in engine.delivered
        )
        # no duplicate trace entries for any frame
        counts = Counter(
            (e["frame_id"], e["kind"]) for e in engine.frame_trace()
        )
        assert all(v == 1 for v in counts.values())
    finally:
        engine.close()


def test_delay_fault_validation():
    engine = RingEngine([2, 2, 2], udp=False)
    with pytest.raises(ValidationError):
        engine.set_delay_egresses([0, 1, 2])
    with pytest.raises(ValidationError):
        engine.set_delay_egresses([7])
    assert engine.set_delay_egresses([2, 0]) == [0, 2]
    engine.clear_delay_egresses()
    assert engine.delay_egresses == set()


def test_full_drain_after_intermittent_timeouts():
    """Random delayed receivers never break delivery, order or capacity."""
    engine = RingEngine([2, 3, 2], udp=True, receive_window=0.08)
    rnd = random.Random(42)
    submitted = 0
    for s in range(N_SWITCHES):
        for k in range(4):
            engine.submit(s, f"flap-{s}-{k}")
            submitted += 1
    try:
        guard = 0
        while engine.has_work() and guard < 200:
            guard += 1
            if rnd.random() < 0.4:
                engine.set_delay_egresses([rnd.randrange(N_SWITCHES)])
            else:
                engine.clear_delay_egresses()
            report = engine.tick()
            assert all(len(q) <= cap for q, cap in zip(engine.queues, engine.caps))
            assert not report.stalled
            # one emission per egress per tick even with time-outs
            per_egress = Counter(r.egress for r in report.io_links if r.attempted)
            assert all(n <= 1 for n in per_egress.values())
        assert not engine.has_work()
        assert len(engine.delivered) == submitted
        assert engine.order_violations() == []
        assert len(set(engine.delivered_ids)) == submitted
    finally:
        engine.clear_delay_egresses()
        engine.close()
