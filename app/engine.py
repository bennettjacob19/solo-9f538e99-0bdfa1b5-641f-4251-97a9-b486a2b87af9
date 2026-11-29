"""Deterministic storage-replication ring engine with real local UDP links.

Topology
--------
Three switches are wired one-way in a ring: S0 -> S1 -> S2 -> S0.
``SWITCHES[i]`` is the name of switch ``i``; switch ``i`` forwards to
``(i + 1) % 3``.

Frames
------
A frame submitted at source ``s`` must travel exactly two hops and is then
consumed by the switch that receives its second hop:

    s --(hop 1)--> (s+1)%3 --(hop 2)--> (s+2)%3, where it is delivered.

So a frame is delivered by the *neighbour of its source*, two switches
downstream.  Each frame carries ``id`` (assigned by the client, unique),
``seq`` (per-source order), ``body`` text, and ``hops`` (0, 1 or 2).

Ticks, slots and the shared receive window
------------------------------------------
Time advances in discrete ticks.  At every tick boundary:

1. **Admission** - frames may move from a source's pending list into the
   source's own outbound queue, within the per-egress slot limit and the
   admission policy (at most one in-network frame per source).
2. **Planning** - every egress may emit at most one frame per tick.  Final
   hops (deliveries) need no target slot; first hops reserve target space.
3. **UDP phase** - every datagram planned for this tick is sent *up front*
   (all sendable egresses emit immediately, none waits for another egress),
   then the engine drains the receiver sockets inside one **shared receive
   window** (default 200 ms) that starts when the tick's first datagram
   leaves.  Each hop carries a per-attempt token (``attempt`` =
   ``tick:egress``), so a datagram left over from a previous, timed-out
   attempt is recognised as stale: it is drained and counted but can never
   be accepted as the retry's receipt and never ends the current wait early.
4. **Commit** - a hop whose datagram is really received (matching frame id,
   hop, source port *and* attempt token) mutates the queues / delivery list
   in this same tick and produces exactly one trace event.  A timed-out hop
   mutates nothing: its frame stays at the head of its original queue and is
   retried on a later tick.

A queue is attached to an egress; occupancy counts both frames that are
parked and frames reserved to be emitted this tick ("已占和已预留").  A frame
that cannot be admitted or forwarded stays at its source / previous hop.

Deadlock avoidance
------------------
The classic three-switch store-and-forward cycle stalls when every egress is
full of hop-1 frames and each one wants the next (full) egress.  The engine
never lets that state arise: it uses *empty-only admission* (a source may only
inject into its own egress while that egress is empty) combined with a strict
**global spare slot**: the sum of queue occupancies is never allowed to reach
the total slot count, so at every tick at least one queue has free space.
Together with "one emission per egress per tick" and two-hop frames whose
final hop needs no queue slot, this guarantees that whenever frames are
outstanding at least one frame advances.  We additionally reserve target
space while planning all first hops so concurrent emissions can never
oversubscribe a queue.

Delivery guarantee
------------------
Per source the pending list is FIFO and admission takes from its head, so
frames enter the network and are delivered in submission order.  A frame is
removed from its queue exactly when it is delivered (its source egress drains
FIFO), so every frame is delivered at most once.  Time-outs never move a
frame, so a retry can never duplicate a delivery or reorder a source.

Fault injection: delayed reads
------------------------------
``set_delay_egresses`` arms one or two egresses whose *next* datagram is read
only on a retry: while armed, that receiver socket is not read at all during
the current tick's receive window, so the sender times out and retries later.
The delayed (old) datagram remains in the socket buffer; when the retry's
fresh datagram arrives, the old one is rejected by its attempt token and the
fresh one is accepted - proving late packets neither count as retry receipts
nor shorten the current wait.
"""

from __future__ import annotations

import json
import os
import socket
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Iterable

SWITCHES = ("sw-a", "sw-b", "sw-c")
N_SWITCHES = len(SWITCHES)
HOP_LIMIT = 2
QUEUE_MIN = 1
QUEUE_MAX = 4
MAX_FRAMES_PER_TICK_PER_EGRESS = 1

# Per-source number of frames that may be in the ring at once.  One frame in
# flight per source is what makes the 3-source / 2-slot sample finish in six
# ticks and keeps the ring free of cyclic waits.
ADMISSION_WINDOW = 1

# Shared receive window for one tick's UDP phase, measured from the instant
# the tick's first datagram is sent.  All egresses share this one deadline,
# so one egress timing out never makes a sendable egress wait its own window.
RECEIVE_WINDOW_SECONDS = 0.2
# Bound on how many stale/foreign datagrams one receive loop will drain, so a
# chatty socket can never pin a tick forever.
STALE_DRAIN_LIMIT = 64
# How many per-link I/O records the in-memory log keeps per egress.
LINK_LOG_LIMIT = 200


class RingError(Exception):
    """Base error for ring operations."""


class ValidationError(RingError):
    """Raised for malformed API input."""


@dataclass
class Frame:
    """A single replication frame travelling around the ring."""

    id: str
    source: int
    seq: int
    body: str
    hops: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "source": self.source,
            "source_name": SWITCHES[self.source],
            "seq": self.seq,
            "body": self.body,
            "hops": self.hops,
        }


@dataclass
class Event:
    """One observable step of one frame during a tick."""

    tick: int
    kind: str  # "admit" | "hop" | "deliver"
    frame_id: str
    source: int
    seq: int
    frm: int
    to: int
    hop: int  # hop number completed (1 or 2); 0 for admission
    body: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "tick": self.tick,
            "kind": self.kind,
            "frame_id": self.frame_id,
            "source": self.source,
            "source_name": SWITCHES[self.source],
            "seq": self.seq,
            "from": self.frm,
            "from_name": SWITCHES[self.frm],
            "to": self.to,
            "to_name": SWITCHES[self.to],
            "hop": self.hop,
            "body": self.body,
        }


@dataclass
class LinkRecord:
    """One egress's send / receive result for one attempted hop in a tick."""

    tick: int
    egress: int
    egress_name: str
    target: int
    target_name: str
    frame_id: str
    hop: int
    attempt: str
    attempted: bool  # False: never sent (dependency timed out)
    tx_ts: float | None
    rx_ts: float | None
    timed_out: bool
    # Datagrams drained while waiting that were not this attempt's receipt
    # (previous-attempt leftovers, foreign traffic, malformed datagrams).
    stale_drained: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "tick": self.tick,
            "egress": self.egress,
            "egress_name": self.egress_name,
            "target": self.target,
            "target_name": self.target_name,
            "frame_id": self.frame_id,
            "hop": self.hop,
            "attempt": self.attempt,
            "attempted": self.attempted,
            "tx_ts": self.tx_ts,
            "rx_ts": self.rx_ts,
            "timed_out": self.timed_out,
            "stale_drained": self.stale_drained,
        }


@dataclass
class TickReport:
    """What happened during one tick."""

    tick: int
    admitted: list[str] = field(default_factory=list)
    # Slots reserved on each egress while planning this tick's first hops.
    reserved: list[int] = field(default_factory=list)
    events: list[Event] = field(default_factory=list)
    # Occupancy after the tick per egress.
    occupancy: list[int] = field(default_factory=list)
    # Pending frames per source after the tick.
    pending: list[int] = field(default_factory=list)
    # Total frames delivered after the tick.
    delivered_total: int = 0
    # True when at least one frame advanced this tick.
    progressed: bool = False
    # True when the tick produced no movement although work remains and no
    # link time-out explains it (a bug guard, should never fire).
    stalled: bool = False
    # True when this tick had link time-outs and not a single hop was
    # received: the run should stop here and resume from the existing queues.
    timeout_blocked: bool = False
    # Frame ids whose hop attempt timed out this tick (frame stays queued).
    timeouts: list[str] = field(default_factory=list)
    # Per-egress UDP I/O records for this tick.
    io_links: list[LinkRecord] = field(default_factory=list)
    # Wall-clock length of the shared receive window in seconds (0 if no
    # datagram was sent this tick).
    window_seconds: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "tick": self.tick,
            "admitted": list(self.admitted),
            "reserved": list(self.reserved),
            "events": [e.to_dict() for e in self.events],
            "occupancy": list(self.occupancy),
            "pending": list(self.pending),
            "delivered_total": self.delivered_total,
            "progressed": self.progressed,
            "stalled": self.stalled,
            "timeout_blocked": self.timeout_blocked,
            "timeouts": list(self.timeouts),
            "io_links": [r.to_dict() for r in self.io_links],
            "window_seconds": self.window_seconds,
        }


@dataclass
class _Plan:
    """A hop planned for a tick."""

    frm: int
    to: int
    frame: Frame
    hop: int  # 1 = first hop, 2 = delivery
    attempt: str
    credit: bool = False  # first hop relying on a delivery freeing a slot


@dataclass
class _PendingRecv:
    """A sent datagram whose receipt is still awaited within the window."""

    plan: _Plan
    record: LinkRecord
    stale_drained: int = 0


class RingEngine:
    """State machine for the three-switch ring.

    All public methods are synchronous and intended to be called while
    holding :attr:`lock`.  A tick first sends every planned datagram and then
    waits on one shared receive-window deadline, so a trace event only exists
    for datagrams that were actually received by the next switch.
    """

    def __init__(
        self,
        queues: Iterable[int] | None = None,
        *,
        host: str | None = None,
        base_port: int = 0,
        udp: bool = True,
        admission_window: int = ADMISSION_WINDOW,
        receive_window: float = RECEIVE_WINDOW_SECONDS,
    ) -> None:
        caps = list(queues) if queues is not None else [2, 2, 2]
        if len(caps) != N_SWITCHES:
            raise ValidationError(f"need {N_SWITCHES} queue sizes")
        for cap in caps:
            if not isinstance(cap, int) or not (QUEUE_MIN <= cap <= QUEUE_MAX):
                raise ValidationError(
                    f"queue sizes must be integers in [{QUEUE_MIN}, {QUEUE_MAX}]"
                )
        if admission_window < 1:
            raise ValidationError("admission window must be >= 1")
        if receive_window <= 0:
            raise ValidationError("receive window must be > 0")
        self.caps = caps
        self.admission_window = admission_window
        self.receive_window = receive_window
        self.lock = threading.RLock()
        self.udp_enabled = udp
        self.host = host or os.environ.get("DRILL_UDP_HOST", "127.0.0.1")
        self._base_port = base_port

        # egress queue per switch; index 0 is the head (next to be emitted)
        self.queues: list[list[Frame]] = [[] for _ in range(N_SWITCHES)]
        self.pending: list[list[Frame]] = [[] for _ in range(N_SWITCHES)]
        self.next_seq = [0] * N_SWITCHES
        self.frame_order: dict[str, int] = {}
        self.delivered: list[Frame] = []
        self.delivered_ids: set[str] = set()
        self.delivered_seq: list[list[Frame]] = [[] for _ in range(N_SWITCHES)]
        self.tick_no = 0
        self.events_log: list[Event] = []
        self.report: TickReport | None = None
        self.history: list[dict[str, Any]] = []
        self._rr = 0  # round-robin start for admission ordering

        # Fault injection: egresses whose next inbound datagram is read only
        # on a later retry.  Indexed by *receiver* (target) switch.
        self.delay_egresses: set[int] = set()
        # Newest-first per-egress link I/O log.
        self.link_log: dict[int, list[LinkRecord]] = {
            i: [] for i in range(N_SWITCHES)
        }

        self._sockets: list[tuple[socket.socket, int]] = []
        if self.udp_enabled:
            self._open_sockets()

    # ------------------------------------------------------------------
    # sockets
    # ------------------------------------------------------------------
    def _open_sockets(self) -> None:
        for i in range(N_SWITCHES):
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            # base_port=0 means "any free port per switch"
            requested = 0 if self._base_port == 0 else self._base_port + i
            sock.bind((self.host, requested))
            # A blocking call is always bounded explicitly by the remaining
            # receive window (see _drain_one); this is just an upper bound.
            sock.settimeout(self.receive_window)
            self._sockets.append((sock, sock.getsockname()[1]))

    @property
    def ports(self) -> list[int]:
        return [port for _, port in self._sockets]

    def close(self) -> None:
        for sock, _ in self._sockets:
            sock.close()
        self._sockets.clear()

    def _build_payload(self, plan: _Plan) -> bytes:
        frame = plan.frame
        return json.dumps(
            {
                "id": frame.id,
                "source": frame.source,
                "seq": frame.seq,
                "body": frame.body,
                "hop": plan.hop,
                "from": plan.frm,
                "to": plan.to,
                "attempt": plan.attempt,
            },
            ensure_ascii=False,
        ).encode("utf-8")

    def _send_datagram(self, plan: _Plan) -> float:
        """Emit one hop's datagram from the sender's own socket.

        Returns the wall-clock send timestamp.  When UDP is disabled the
        engine runs as a pure state machine and no datagram is sent.
        """
        if not self.udp_enabled:
            return 0.0
        payload = self._build_payload(plan)
        tx = self._sockets[plan.frm][0]
        tx.sendto(payload, (self.host, self.ports[plan.to]))
        return time.time()

    def _matches(self, echoed: Any, addr: Any, plan: _Plan) -> bool:
        """A datagram counts as this attempt's receipt only if everything,
        including the per-attempt token and the sender port, matches."""
        if not isinstance(echoed, dict):
            return False
        frame = plan.frame
        return (
            echoed.get("id") == frame.id
            and echoed.get("hop") == plan.hop
            and echoed.get("from") == plan.frm
            and echoed.get("to") == plan.to
            and echoed.get("attempt") == plan.attempt
            and addr is not None
            and addr[1] == self.ports[plan.frm]
        )

    def _drain_one(self, plan: _Plan, timeout: float) -> tuple[bool, bool]:
        """One bounded receive attempt on the target socket.

        ``timeout`` is the time left in the tick's shared window.  Returns
        ``(matched, stale)``:

        * ``matched`` - the datagram received is this attempt's receipt;
        * ``stale``   - something was received but it is not the receipt (a
          previous attempt's late packet, foreign or malformed traffic).
        """
        rx = self._sockets[plan.to][0]
        rx.settimeout(max(0.001, timeout))
        try:
            data, addr = rx.recvfrom(65535)
        except socket.timeout:
            return False, False
        except OSError:
            return False, False
        try:
            echoed = json.loads(data.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return False, True
        if self._matches(echoed, addr, plan):
            return True, False
        return False, True

    # ------------------------------------------------------------------
    # fault injection
    # ------------------------------------------------------------------
    def set_delay_egresses(self, egresses: Iterable[int]) -> list[int]:
        """Arm the chosen one-or-two receiver egresses for a delayed read.

        An armed egress is not read during the next tick's receive window;
        its inbound datagram therefore times out and is only read on the
        retry.  The flag stays armed until a receiver actually drains the
        delayed datagram (or the fault is cleared), so no fault is silently
        lost when the chosen egress has no inbound traffic that tick.
        """
        chosen = sorted(set(int(e) for e in egresses))
        for e in chosen:
            if not (0 <= e < N_SWITCHES):
                raise ValidationError(
                    f"delay egress must be in 0..{N_SWITCHES - 1}"
                )
        if len(chosen) > 2:
            raise ValidationError("at most two egresses may be delayed")
        with self.lock:
            self.delay_egresses = set(chosen)
            return list(self.delay_egresses)

    def clear_delay_egresses(self) -> None:
        with self.lock:
            self.delay_egresses.clear()

    # ------------------------------------------------------------------
    # submission
    # ------------------------------------------------------------------
    def submit(
        self, source: int, body: str, *, frame_id: str | None = None
    ) -> Frame:
        """Append a frame to ``source``'s pending list.

        ``frame_id`` is optional; when omitted a unique id is generated.  The
        frame is *not* in the ring yet; it is admitted at the next tick if
        the admission policy allows it.
        """
        if not isinstance(source, int) or not (0 <= source < N_SWITCHES):
            raise ValidationError("source must be 0, 1 or 2")
        if not isinstance(body, str) or not body:
            raise ValidationError("body must be a non-empty string")
        if len(body) > 4096:
            raise ValidationError("body is limited to 4096 characters")
        if frame_id is None:
            frame_id = f"{SWITCHES[source]}#{self.next_seq[source] + 1}"
        if not isinstance(frame_id, str) or not frame_id:
            raise ValidationError("frame id must be a non-empty string")
        if frame_id in self.frame_order:
            raise ValidationError(f"duplicate frame id: {frame_id}")
        frame = Frame(
            id=frame_id, source=source, seq=self.next_seq[source], body=body
        )
        self.next_seq[source] += 1
        self.frame_order[frame_id] = source
        self.pending[source].append(frame)
        return frame

    def _outstanding(self, source: int) -> int:
        return sum(1 for q in self.queues for f in q if f.source == source)

    # ------------------------------------------------------------------
    # tick
    # ------------------------------------------------------------------
    def tick(self) -> TickReport:
        """Advance the ring by one tick and return what happened.

        A tick never raises on a link time-out: timed-out hops leave their
        frames in the original queues for a later retry, while hops received
        inside the shared window are committed and traced in this same tick.
        """
        with self.lock:
            self.tick_no += 1
            tick = self.tick_no
            report = TickReport(tick=tick)
            events: list[Event] = []

            total_slots = sum(self.caps)
            # --- admission -------------------------------------------
            occupancy = sum(len(q) for q in self.queues)
            for offset in range(N_SWITCHES):
                s = (self._rr + offset) % N_SWITCHES
                if not self.pending[s]:
                    continue
                if self._outstanding(s) >= self.admission_window:
                    continue
                if self.queues[s]:
                    # empty-only admission: never inject next to a frame that
                    # is itself waiting for the same egress.
                    continue
                if occupancy + 1 > total_slots - 1:
                    # always keep one slot free across the ring
                    continue
                frame = self.pending[s].pop(0)
                self.queues[s].append(frame)
                occupancy += 1
                report.admitted.append(frame.id)
                events.append(
                    Event(
                        tick=tick,
                        kind="admit",
                        frame_id=frame.id,
                        source=frame.source,
                        seq=frame.seq,
                        frm=s,
                        to=s,
                        hop=0,
                        body=frame.body,
                    )
                )
            self._rr = (self._rr + 1) % N_SWITCHES

            # --- plan movements --------------------------------------
            # Delivery is possible for a front frame that already made its
            # first hop.  Final hops do not need target capacity, so plan
            # them first and use their departure as capacity credit for
            # first hops that target the same egress.
            delivery_queues: set[int] = set()
            for i in range(N_SWITCHES):
                if self.queues[i] and self.queues[i][0].hops == HOP_LIMIT - 1:
                    delivery_queues.add(i)

            reserved = [0] * N_SWITCHES
            delivery_plans: list[_Plan] = []
            first_plans: list[_Plan] = []
            for i in range(N_SWITCHES):
                if i in delivery_queues:
                    frame = self.queues[i][0]
                    j = (i + 1) % N_SWITCHES
                    delivery_plans.append(
                        _Plan(
                            frm=i,
                            to=j,
                            frame=frame,
                            hop=HOP_LIMIT,
                            attempt=f"{tick}:{i}",
                        )
                    )
                    continue
                if not self.queues[i]:
                    continue
                frame = self.queues[i][0]
                if frame.hops != 0:
                    continue
                j = (i + 1) % N_SWITCHES
                credit = 1 if j in delivery_queues else 0
                if self.caps[j] - len(self.queues[j]) + credit - reserved[j] > 0:
                    reserved[j] += 1
                    first_plans.append(
                        _Plan(
                            frm=i,
                            to=j,
                            frame=frame,
                            hop=1,
                            attempt=f"{tick}:{i}",
                            credit=bool(credit),
                        )
                    )

            # --- UDP phase: send everything up front -----------------
            # Every sendable egress emits immediately; no egress waits for
            # another egress's receiver.  Credit first hops (whose target
            # slot only exists if a delivery succeeds) are held back and
            # emitted as soon as that delivery is received.
            pending: list[_PendingRecv] = []
            deferred: list[_Plan] = []
            window_start: float | None = None

            def make_record(plan: _Plan, attempted: bool, tx_ts: float) -> LinkRecord:
                return LinkRecord(
                    tick=tick,
                    egress=plan.frm,
                    egress_name=SWITCHES[plan.frm],
                    target=plan.to,
                    target_name=SWITCHES[plan.to],
                    frame_id=plan.frame.id,
                    hop=plan.hop,
                    attempt=plan.attempt,
                    attempted=attempted,
                    tx_ts=tx_ts if attempted and self.udp_enabled else None,
                    rx_ts=None,
                    timed_out=False,
                )

            def emit(plan: _Plan) -> _PendingRecv | None:
                # Re-check the head: admission never overtakes a queued head
                # frame, but stay defensive against stale plan references.
                if (
                    not self.queues[plan.frm]
                    or self.queues[plan.frm][0] is not plan.frame
                ):
                    return None
                tx_ts = self._send_datagram(plan)
                record = make_record(plan, True, tx_ts)
                item = _PendingRecv(plan=plan, record=record)
                pending.append(item)
                return item

            for plan in delivery_plans:
                emit(plan)
            for plan in first_plans:
                if plan.credit:
                    deferred.append(plan)
                else:
                    emit(plan)

            if pending and self.udp_enabled:
                # The shared window starts with the tick's first datagram.
                window_start = time.monotonic()
            deadline = (
                window_start + self.receive_window
                if window_start is not None
                else 0.0
            )

            received: dict[tuple[int, int], _PendingRecv] = {}

            def release_credit_hops() -> None:
                """Send first hops whose dependency delivery just arrived."""
                if not deferred:
                    return
                freed = {
                    item.plan.to
                    for item in received.values()
                    if item.plan.hop == HOP_LIMIT
                }
                remaining: list[_Plan] = []
                for plan in deferred:
                    if plan.to not in freed:
                        remaining.append(plan)
                        continue
                    if len(self.queues[plan.to]) >= self.caps[plan.to]:
                        # Kept explicit: reservation says this cannot happen,
                        # but never overrun a queue.
                        record = make_record(plan, False, 0.0)
                        record.timed_out = True
                        report.io_links.append(record)
                        report.timeouts.append(plan.frame.id)
                        self._log_link(record)
                        continue
                    emit(plan)
                deferred[:] = remaining

            def wait_loop() -> None:
                """Drain receiver sockets until every send is matched, the
                shared deadline passes, or the only waiters are fault-delayed
                receivers that must not be read this tick."""
                nonlocal window_start
                while pending:
                    active = [
                        item
                        for item in pending
                        if not (
                            self.udp_enabled and item.plan.to in self.delay_egresses
                        )
                    ]
                    if not active:
                        # Only fault-delayed receivers remain: their sockets
                        # must not be read, but the shared window still runs
                        # its full course so their senders time out at the
                        # same deadline as every other egress.
                        if not self.udp_enabled:
                            return
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            return
                        time.sleep(min(remaining, 0.01))
                        continue
                    item = active[0]
                    plan = item.plan
                    if not self.udp_enabled:
                        # Pure state machine: the hop is received immediately.
                        matched, stale = True, False
                    else:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            return  # shared window elapsed
                        matched, stale = self._drain_one(plan, remaining)
                    if stale:
                        # A late/foreign packet neither completes nor aborts
                        # this attempt: count it and keep waiting.
                        item.stale_drained += 1
                        if item.stale_drained >= STALE_DRAIN_LIMIT:
                            return
                        continue
                    if matched:
                        item.record.rx_ts = time.time() if self.udp_enabled else None
                        received[(plan.frm, plan.to)] = item
                        pending.remove(item)
                        # A dependency delivery may just have freed a slot;
                        # send the waiting credit hop inside the same window.
                        release_credit_hops()
                    else:
                        # Socket time-out within the shared window: this
                        # egress is done for this tick, others keep going.
                        pending.remove(item)
                        item.record.timed_out = True
                        report.timeouts.append(plan.frame.id)
                        report.io_links.append(item.record)
                        self._log_link(item.record)

            wait_loop()

            # Credit hops whose dependency delivery never arrived are not
            # sent this tick; their frames stay queued for the next retry.
            for plan in deferred:
                record = make_record(plan, False, 0.0)
                record.timed_out = True
                report.io_links.append(record)
                report.timeouts.append(plan.frame.id)
                self._log_link(record)

            # Anything still unmatched has timed out (or is fault-delayed)
            # inside the shared window.
            for item in pending:
                item.record.timed_out = True
                item.record.stale_drained = item.stale_drained
                report.timeouts.append(item.plan.frame.id)
                report.io_links.append(item.record)
                self._log_link(item.record)

            # --- commit: mutate state only for received hops ----------
            # Deliveries first so the freed slots exist for the first hops.
            received_items = sorted(
                received.values(), key=lambda item: item.plan.hop, reverse=True
            )
            for item in received_items:
                plan = item.plan
                frame = plan.frame
                if (
                    not self.queues[plan.frm]
                    or self.queues[plan.frm][0] is not frame
                ):
                    # The frame is no longer where the plan expected it; skip
                    # rather than corrupt the queues.
                    continue
                if plan.hop == HOP_LIMIT:
                    self.queues[plan.frm].pop(0)
                    frame.hops = HOP_LIMIT
                    self.delivered.append(frame)
                    self.delivered_ids.add(frame.id)
                    self.delivered_seq[frame.source].append(frame)
                    report.progressed = True
                    events.append(
                        Event(
                            tick=tick,
                            kind="deliver",
                            frame_id=frame.id,
                            source=frame.source,
                            seq=frame.seq,
                            frm=plan.frm,
                            to=plan.to,
                            hop=HOP_LIMIT,
                            body=frame.body,
                        )
                    )
                else:
                    if len(self.queues[plan.to]) >= self.caps[plan.to]:
                        # Capacity vanished (depended-on delivery timed out):
                        # the receipt cannot be committed this tick.  The
                        # frame stays put and retries; count it as a time-out
                        # even though the datagram did arrive.
                        item.record.timed_out = True
                        report.timeouts.append(frame.id)
                        continue
                    self.queues[plan.frm].pop(0)
                    frame.hops = 1
                    self.queues[plan.to].append(frame)
                    report.progressed = True
                    events.append(
                        Event(
                            tick=tick,
                            kind="hop",
                            frame_id=frame.id,
                            source=frame.source,
                            seq=frame.seq,
                            frm=plan.frm,
                            to=plan.to,
                            hop=1,
                            body=frame.body,
                        )
                    )
                item.record.stale_drained = item.stale_drained
                report.io_links.append(item.record)
                self._log_link(item.record)
                # A successful receive disarms the delayed-read fault on
                # that receiver.
                self.delay_egresses.discard(plan.to)

            # --- bookkeeping -----------------------------------------
            report.events = events
            report.reserved = reserved
            report.occupancy = [len(q) for q in self.queues]
            report.pending = [len(p) for p in self.pending]
            report.delivered_total = len(self.delivered)
            if window_start is not None:
                report.window_seconds = max(
                    0.0, time.monotonic() - window_start
                )
            # Stable ordering for the UI / assertions: received first, then
            # time-outs; within a group by egress.
            report.io_links.sort(key=lambda r: (r.timed_out, r.egress))
            if not report.progressed and self.has_work():
                if report.timeouts:
                    report.timeout_blocked = True
                else:
                    report.stalled = True
            self.report = report
            self.events_log.extend(events)
            self.history.append(report.to_dict())
            return report

    def _log_link(self, record: LinkRecord) -> None:
        log = self.link_log[record.egress]
        log.insert(0, record)
        if len(log) > LINK_LOG_LIMIT:
            del log[LINK_LOG_LIMIT:]

    def has_work(self) -> bool:
        return (
            any(self.pending)
            or any(self.queues)
            or len(self.delivered) < len(self.frame_order)
        )

    # ------------------------------------------------------------------
    # introspection
    # ------------------------------------------------------------------
    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            queues = []
            for i, q in enumerate(self.queues):
                queues.append(
                    {
                        "switch": SWITCHES[i],
                        "index": i,
                        "capacity": self.caps[i],
                        "used": len(q),
                        "frames": [f.to_dict() for f in q],
                    }
                )
            pending = []
            for i, p in enumerate(self.pending):
                pending.append(
                    {
                        "switch": SWITCHES[i],
                        "index": i,
                        "count": len(p),
                        "frames": [f.to_dict() for f in p],
                    }
                )
            return {
                "tick": self.tick_no,
                "switch_order": list(SWITCHES),
                "links": [
                    {"from": SWITCHES[i], "to": SWITCHES[(i + 1) % N_SWITCHES]}
                    for i in range(N_SWITCHES)
                ],
                "queues": queues,
                "pending": pending,
                "delivered": [f.to_dict() for f in self.delivered],
                "delivered_count": len(self.delivered),
                "submitted_count": len(self.frame_order),
                "frame_order": dict(self.frame_order),
                "admission_window": self.admission_window,
                "receive_window_seconds": self.receive_window,
                "udp_ports": self.ports,
                "delay_egresses": sorted(self.delay_egresses),
                "link_log": {
                    SWITCHES[i]: [r.to_dict() for r in log]
                    for i, log in self.link_log.items()
                },
                "last_report": self.report.to_dict() if self.report else None,
                "history": self.history,
            }

    def frame_trace(self) -> list[dict[str, Any]]:
        """All recorded per-frame steps, ordered by tick."""
        with self.lock:
            return [e.to_dict() for e in self.events_log]

    def order_violations(self) -> list[dict[str, Any]]:
        """Return frames delivered out of per-source submission order."""
        violations: list[dict[str, Any]] = []
        for s in range(N_SWITCHES):
            seen = -1
            for frame in self.delivered_seq[s]:
                if frame.seq <= seen:
                    violations.append(
                        {
                            "source": s,
                            "source_name": SWITCHES[s],
                            "seq": frame.seq,
                            "frame_id": frame.id,
                        }
                    )
                seen = max(seen, frame.seq)
        return violations


def build_sample_engine(
    queues: Iterable[int] | None = None, **kwargs: Any
) -> RingEngine:
    """Three sources x three frames, two slots per egress (the built-in sample)."""
    engine = RingEngine(queues if queues is not None else [2, 2, 2], **kwargs)
    for s in range(N_SWITCHES):
        letter = chr(ord("A") + s)
        for k in range(3):
            engine.submit(s, f"replica-frame {letter}{k + 1}", frame_id=f"{letter}{k + 1}")
    return engine


def run_ticks(engine: RingEngine, n: int) -> list[TickReport]:
    return [engine.tick() for _ in range(n)]
