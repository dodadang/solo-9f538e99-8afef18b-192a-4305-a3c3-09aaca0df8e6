"""802.1Qbv 单出口换表演练调度器。

时间一律使用整数纳秒（ns）。门控表（GCL）由若干表项组成，每个表项给出
本时段内开门的队列集合与时段长度，整表循环：

* 旧表按请求给出的基准时刻（old_base_time_ns）循环；
* 新表从生效时刻（effective time）起循环；
* 出口只在空闲时切表：调度器不会安排跨越生效时刻的帧，旧表下的开门窗口
  在生效时刻处被截断，生效时刻起的窗口由新表决定；
* 一帧必须在其所属队列一段连续开门窗口内发完（不允许跨关门）；
* 单出口同一时刻只发一帧；每个队列内部严格按到达顺序（FIFO）发送；
* 多个队列同时可发时按 802.1Q 严格优先级，队列号大者优先；
* 控制帧必须在各自截止时刻前发完，普通帧可任意延后。
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Optional

NS_PER_SEC = 1_000_000_000


# ---------------------------------------------------------------------------
# 门控表
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class GclEntrySpec:
    open_queues: frozenset[int]
    duration_ns: int


@dataclass(frozen=True)
class GclSpec:
    entries: tuple[GclEntrySpec, ...]
    cycle_ns: int
    # 每个队列在一个周期内的开门窗口（相对周期起点，已合并相邻表项）
    windows: dict[int, tuple[tuple[int, int], ...]]


def build_gcl(entries: list[tuple[set[int], int]]) -> GclSpec:
    """entries: [(open_queues, duration_ns), ...]，至少一项，时长均为正。"""
    if not entries:
        raise ValueError("门控表至少需要一个表项")
    norm: list[GclEntrySpec] = []
    for open_queues, duration in entries:
        if duration <= 0:
            raise ValueError("门控表项时长必须为正")
        norm.append(GclEntrySpec(frozenset(open_queues), duration))
    cycle = sum(e.duration_ns for e in norm)

    windows: dict[int, list[list[int]]] = {}
    offset = 0
    for entry in norm:
        for q in entry.open_queues:
            ws = windows.setdefault(q, [])
            if ws and ws[-1][1] == offset:  # 与上一表项连续开门，合并
                ws[-1][1] = offset + entry.duration_ns
            else:
                ws.append([offset, offset + entry.duration_ns])
        offset += entry.duration_ns

    frozen = {q: tuple((a, b) for a, b in ws) for q, ws in windows.items()}
    return GclSpec(tuple(norm), cycle, frozen)


def _iter_windows(spec: GclSpec, anchor_ns: int, queue: int, from_ns: int):
    """从包含 from_ns 的周期起，按时间顺序产出该队列合并后的开门窗口。

    跨周期边界仍连续开门的窗口会被合并。调用方需保证该队列在周期内
    至少有一个窗口，且窗口不覆盖整个周期（常开情形已特判）。
    """
    wins = spec.windows[queue]
    cycle = spec.cycle_ns
    off = (from_ns - anchor_ns) % cycle
    k = (from_ns - anchor_ns - off) // cycle
    pend_start: Optional[int] = None
    pend_end: Optional[int] = None
    while True:
        base = anchor_ns + k * cycle
        for rel_start, rel_end in wins:
            ws, we = base + rel_start, base + rel_end
            if pend_start is not None and ws == pend_end:
                pend_end = we  # 跨周期连续开门，合并
            else:
                if pend_start is not None:
                    yield pend_start, pend_end  # type: ignore[misc]
                pend_start, pend_end = ws, we
        k += 1


def next_fit_start(
    spec: GclSpec,
    anchor_ns: int,
    queue: int,
    t_ns: int,
    tx_ns: int,
    limit_ns: Optional[int] = None,
) -> Optional[int]:
    """该队列在 t_ns 之后（含）最早能完整容纳 tx_ns 的发送起点。

    窗口被 limit_ns 截断（用于旧表在生效时刻处截断）；返回 None 表示
    在（截断后的）门控表下永远找不到能容纳该帧的连续开门窗口。
    """
    wins = spec.windows.get(queue)
    if not wins:
        return None  # 该队列在此表下从不开门
    cycle = spec.cycle_ns

    # 常开特判：唯一窗口覆盖整个周期
    if len(wins) == 1 and wins[0][0] == 0 and wins[0][1] == cycle:
        if limit_ns is not None and t_ns + tx_ns > limit_ns:
            return None
        return t_ns

    scan_until = t_ns + cycle  # 一个完整周期内可见所有不同窗口
    for ws, we in _iter_windows(spec, anchor_ns, queue, t_ns):
        if limit_ns is not None and ws >= limit_ns:
            return None
        eff_we = we if limit_ns is None else min(we, limit_ns)
        start = t_ns if t_ns > ws else ws
        if start + tx_ns <= eff_we:
            return start
        if ws >= scan_until:
            return None
    return None  # 不可达


def fitting_start(
    old: GclSpec,
    old_anchor_ns: int,
    new: Optional[GclSpec],
    switch_ns: Optional[int],
    queue: int,
    t_ns: int,
    tx_ns: int,
) -> Optional[int]:
    """考虑换表后，该队列最早可完整发完一帧的起点。

    switch_ns 为 None 表示永不换表（沿用旧表基线）；新表锚定在生效时刻。
    """
    if switch_ns is None:
        return next_fit_start(old, old_anchor_ns, queue, t_ns, tx_ns)
    if t_ns < switch_ns:
        s = next_fit_start(old, old_anchor_ns, queue, t_ns, tx_ns, limit_ns=switch_ns)
        if s is not None:
            return s
        t_ns = switch_ns
    assert new is not None
    return next_fit_start(new, switch_ns, queue, t_ns, tx_ns)


# ---------------------------------------------------------------------------
# 仿真
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SimFrame:
    frame_id: str
    queue: int
    seq: int  # 输入顺序，同刻到达时打破平局
    arrival_ns: int
    tx_ns: int
    is_control: bool
    deadline_ns: Optional[int]


@dataclass(frozen=True)
class SentInterval:
    frame_id: str
    queue: int
    start_ns: int
    end_ns: int
    table: str  # "old" | "new"


@dataclass(frozen=True)
class Conflict:
    type: str  # unschedulable | not_scheduled | deadline_missed
    frame_id: Optional[str]
    message: str


@dataclass
class SimResult:
    feasible: bool
    schedule: list[SentInterval] = field(default_factory=list)
    conflicts: list[Conflict] = field(default_factory=list)
    port_busy_ns: int = 0
    first_tx_start_ns: Optional[int] = None
    last_tx_end_ns: Optional[int] = None


def tx_time_ns(wire_bytes: int, link_rate_bps: int) -> int:
    """按线上总字节数计算占线时间（向上取整到 ns）。"""
    bits = wire_bytes * 8
    return (bits * NS_PER_SEC + link_rate_bps - 1) // link_rate_bps


def simulate(
    frames: list[SimFrame],
    old: GclSpec,
    old_anchor_ns: int,
    new: Optional[GclSpec] = None,
    switch_ns: Optional[int] = None,
) -> SimResult:
    """事件驱动仿真单出口发送过程，返回发送区间与冲突。"""
    arrivals = sorted(frames, key=lambda f: (f.arrival_ns, f.seq))
    queues: dict[int, deque[SimFrame]] = {}
    sent: list[SentInterval] = []
    conflicts: list[Conflict] = []

    n = len(arrivals)
    ai = 0
    remaining = n
    now = arrivals[0].arrival_ns if arrivals else 0

    max_steps = 1_000_000 + 16 * n
    steps = 0

    while remaining > 0:
        steps += 1
        if steps > max_steps:
            raise RuntimeError("仿真未收敛（步数超限），请检查门控表与帧记录")

        while ai < n and arrivals[ai].arrival_ns <= now:
            f = arrivals[ai]
            ai += 1
            queues.setdefault(f.queue, deque()).append(f)

        heads = [(q, dq[0]) for q, dq in queues.items() if dq]
        if not heads:
            if ai < n:
                now = arrivals[ai].arrival_ns
                continue
            break

        best_q: Optional[int] = None
        starts: dict[int, int] = {}
        blocked: Optional[tuple[int, SimFrame]] = None
        for q, f in heads:
            s = fitting_start(old, old_anchor_ns, new, switch_ns, q, now, f.tx_ns)
            if s is None:
                blocked = (q, f)
                break
            starts[q] = s
            if s == now and (best_q is None or q > best_q):
                best_q = q  # 严格优先级：队列号大者优先

        if blocked is not None:
            q, f = blocked
            conflicts.append(
                Conflict(
                    "unschedulable",
                    f.frame_id,
                    f"帧 {f.frame_id}（队列 {q}）在门控表下找不到能完整容纳 "
                    f"{f.tx_ns}ns 占线的连续开门窗口，该队列被队头阻塞",
                )
            )
            break

        if best_q is not None:
            f = queues[best_q].popleft()
            start, end = now, now + f.tx_ns
            table = "new" if (switch_ns is not None and start >= switch_ns) else "old"
            sent.append(SentInterval(f.frame_id, best_q, start, end, table))
            now = end
            remaining -= 1
            continue

        # 当前无人能发：推进到最近的事件（某队列下次可发 / 下一帧到达）
        nxt = min(starts.values())
        if ai < n:
            nxt = min(nxt, arrivals[ai].arrival_ns)
        now = nxt

    if remaining > 0:  # 因队头阻塞提前结束
        sent_ids = {s.frame_id for s in sent}
        for f in frames:
            if f.frame_id not in sent_ids:
                conflicts.append(
                    Conflict("not_scheduled", f.frame_id, f"帧 {f.frame_id} 未能安排发送")
                )

    by_id = {f.frame_id: f for f in frames}
    for s in sent:
        f = by_id[s.frame_id]
        if f.is_control and f.deadline_ns is not None and s.end_ns > f.deadline_ns:
            conflicts.append(
                Conflict(
                    "deadline_missed",
                    f.frame_id,
                    f"控制帧 {f.frame_id} 完成时刻 {s.end_ns}ns 超过截止时刻 "
                    f"{f.deadline_ns}ns（晚 {s.end_ns - f.deadline_ns}ns）",
                )
            )

    busy = sum(s.end_ns - s.start_ns for s in sent)
    return SimResult(
        feasible=not conflicts,
        schedule=sent,
        conflicts=conflicts,
        port_busy_ns=busy,
        first_tx_start_ns=sent[0].start_ns if sent else None,
        last_tx_end_ns=sent[-1].end_ns if sent else None,
    )
