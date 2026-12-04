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

多候选演练采用**共享前缀 + 快照分叉**（见 :func:`run_shared_prefix` 与
:func:`resume_simulation`）：所有候选与沿用旧表的基线在最早候选时刻之前
共用同一段不受切换影响的发帧过程，该段只演练一次、发送明细只留存一份；
到达首个分歧点（一帧按旧表本可发完但会跨过切换点、旧表截断后队头在切换
前无窗口可发、或时间推进到切换点）后再为基线和各候选分叉独立续演。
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
    stats: Optional["SimStats"] = None,
) -> Optional[int]:
    """考虑换表后，该队列最早可完整发完一帧的起点。

    switch_ns 为 None 表示永不换表（沿用旧表基线）；新表锚定在生效时刻。
    每次 next_fit_start 窗口适配计入 stats.fit_calls（旧表截断后还要查
    新表时记两次）。
    """
    if switch_ns is None:
        s = next_fit_start(old, old_anchor_ns, queue, t_ns, tx_ns)
        if stats is not None:
            stats.fit_calls += 1
        return s
    if t_ns < switch_ns:
        s = next_fit_start(old, old_anchor_ns, queue, t_ns, tx_ns, limit_ns=switch_ns)
        if stats is not None:
            stats.fit_calls += 1
        if s is not None:
            return s
        t_ns = switch_ns
    assert new is not None
    s = next_fit_start(new, switch_ns, queue, t_ns, tx_ns)
    if stats is not None:
        stats.fit_calls += 1
    return s


# ---------------------------------------------------------------------------
# 仿真数据结构
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SimFrame:
    frame_id: str
    queue: int
    seq: int  # 输入顺序，同刻到达打破平局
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


@dataclass
class SimStats:
    """演练过程的工作量计数器（用于优化前后实测对比）。"""

    fit_calls: int = 0          # next_fit_start 窗口适配调用次数（核心调度判定次数）
    prefix_recheck_calls: int = 0  # 共享前缀中为识别跨切换点帧额外做的旧表复判次数
    tx_events: int = 0          # 实际安排发送的事件数
    forks: int = 0              # 从分叉快照续演的次数（基线 + 各候选）


@dataclass
class SimSnapshot:
    """某一仿真时刻的可分叉状态：帧对象不可变，各分叉只复制队列容器。"""

    arrivals: tuple[SimFrame, ...]
    ai: int
    queues: dict[int, deque[SimFrame]]
    now: int
    remaining: int

    def fork(self) -> "SimSnapshot":
        return SimSnapshot(
            arrivals=self.arrivals,
            ai=self.ai,
            queues={q: deque(dq) for q, dq in self.queues.items()},
            now=self.now,
            remaining=self.remaining,
        )


@dataclass
class SuffixResult:
    """从某个快照续演到结束（或队头停发）的结果。"""

    terminal: str  # "drained" | "unschedulable"
    sent: list[SentInterval]
    blocked: Optional[tuple[int, SimFrame]]
    snapshot: SimSnapshot  # 续演结束时的状态


@dataclass
class PrefixResult:
    """共享前缀演练结果：分叉点快照 + 全部分叉共用的发送明细（只存一份）。"""

    diverged: bool
    reason: Optional[str]  # reach_horizon | head_straddles_horizon | truncated_no_fit | None
    snapshot: SimSnapshot
    shared_sent: list[SentInterval]


def tx_time_ns(wire_bytes: int, link_rate_bps: int) -> int:
    """按线上总字节数计算占线时间（向上取整到 ns）。"""
    bits = wire_bytes * 8
    return (bits * NS_PER_SEC + link_rate_bps - 1) // link_rate_bps


# ---------------------------------------------------------------------------
# 仿真引擎
# ---------------------------------------------------------------------------


def _run_engine(
    snap: SimSnapshot,
    old: GclSpec,
    old_anchor_ns: int,
    new: Optional[GclSpec],
    switch_ns: Optional[int],
    stats: SimStats,
) -> SuffixResult:
    """从快照出发的事件驱动仿真，返回续演结果。

    switch_ns 为 None 表示沿用旧表（基线）；否则旧表窗口在 switch_ns 处
    截断，之后由新表决定。
    """
    arrivals = snap.arrivals
    n = len(arrivals)
    ai = snap.ai
    queues = snap.queues
    now = snap.now
    remaining = snap.remaining
    sent: list[SentInterval] = []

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
            s = fitting_start(old, old_anchor_ns, new, switch_ns, q, now, f.tx_ns, stats)
            if s is None:
                blocked = (q, f)
                break
            starts[q] = s
            if s == now and (best_q is None or q > best_q):
                best_q = q  # 严格优先级：队列号大者优先

        if blocked is not None:
            return SuffixResult(
                terminal="unschedulable",
                sent=sent,
                blocked=blocked,
                snapshot=SimSnapshot(arrivals, ai, queues, now, remaining),
            )

        if best_q is not None:
            f = queues[best_q].popleft()
            start, end = now, now + f.tx_ns
            table = "new" if (switch_ns is not None and start >= switch_ns) else "old"
            sent.append(SentInterval(f.frame_id, best_q, start, end, table))
            now = end
            remaining -= 1
            stats.tx_events += 1
            continue

        # 当前无人能发：推进到最近的事件（某队列下次可发 / 下一帧到达）
        nxt = min(starts.values())
        if ai < n:
            nxt = min(nxt, arrivals[ai].arrival_ns)
        now = nxt

    return SuffixResult(
        terminal="drained",
        sent=sent,
        blocked=None,
        snapshot=SimSnapshot(arrivals, ai, queues, now, remaining),
    )


def _unschedulable_conflict(q: int, f: SimFrame) -> Conflict:
    return Conflict(
        "unschedulable",
        f.frame_id,
        f"帧 {f.frame_id}（队列 {q}）在门控表下找不到能完整容纳 "
        f"{f.tx_ns}ns 占线的连续开门窗口，该队列被队头阻塞",
    )


def _finalize(
    frames: list[SimFrame],
    sent: list[SentInterval],
    blocked: Optional[tuple[int, SimFrame]],
) -> SimResult:
    """按历史 simulate 的同一顺序汇总冲突与统计，保证回包逐字段一致。"""
    conflicts: list[Conflict] = []
    if blocked is not None:
        q, f = blocked
        conflicts.append(_unschedulable_conflict(q, f))
        sent_ids = {s.frame_id for s in sent}
        for fr in frames:
            if fr.frame_id not in sent_ids:
                conflicts.append(
                    Conflict("not_scheduled", fr.frame_id, f"帧 {fr.frame_id} 未能安排发送")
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


def simulate(
    frames: list[SimFrame],
    old: GclSpec,
    old_anchor_ns: int,
    new: Optional[GclSpec] = None,
    switch_ns: Optional[int] = None,
    stats: Optional[SimStats] = None,
) -> SimResult:
    """事件驱动仿真单出口发送过程，返回发送区间与冲突（单次独立演练）。"""
    if stats is None:
        stats = SimStats()
    arrivals = tuple(sorted(frames, key=lambda f: (f.arrival_ns, f.seq)))
    now = arrivals[0].arrival_ns if arrivals else 0
    snap = SimSnapshot(arrivals, 0, {}, now, len(arrivals))
    suffix = _run_engine(snap, old, old_anchor_ns, new, switch_ns, stats)
    return _finalize(frames, suffix.sent, suffix.blocked)


# ---------------------------------------------------------------------------
# 共享前缀 + 快照分叉
# ---------------------------------------------------------------------------


def run_shared_prefix(
    frames: list[SimFrame],
    old: GclSpec,
    old_anchor_ns: int,
    horizon_ns: int,
    stats: SimStats,
) -> PrefixResult:
    """演练所有方案共用的发帧前段（最早候选时刻 horizon_ns 之前）。

    本段内不存在换表，旧表窗口在 horizon_ns 处截断。每个决策点只做一次
    截断旧表适配；当且仅当出现以下分歧点之一时停下并产出快照，交由各
    方案按自己的新旧表续演：

    * ``reach_horizon``：时间推进到切换点，各候选此刻起按自己的表续演；
    * ``head_straddles_horizon``：某队头按未截断旧表本可立刻发完，但其
      发送区间会跨过 horizon_ns —— 基线会发、候选必须在切换点重判队头；
    * ``truncated_no_fit``：截断旧表下某队头在切换前找不到能发完的窗口，
      基线是否停发、候选能否借新表发出，都必须各自重判。

    不跨过 horizon_ns 的帧，截断前后适配结果完全相同，因此共享段内的
    每个动作与各方案独立演练的对应动作逐帧一致。
    """
    arrivals = tuple(sorted(frames, key=lambda f: (f.arrival_ns, f.seq)))
    n = len(arrivals)
    queues: dict[int, deque[SimFrame]] = {}
    shared_sent: list[SentInterval] = []
    ai = 0
    remaining = n
    now = arrivals[0].arrival_ns if arrivals else 0

    max_steps = 1_000_000 + 16 * n
    steps = 0

    def _fork(reason: str) -> PrefixResult:
        return PrefixResult(
            diverged=True,
            reason=reason,
            snapshot=SimSnapshot(arrivals, ai, queues, now, remaining),
            shared_sent=shared_sent,
        )

    while remaining > 0:
        steps += 1
        if steps > max_steps:
            raise RuntimeError("仿真未收敛（步数超限），请检查门控表与帧记录")

        while ai < n and arrivals[ai].arrival_ns <= now:
            f = arrivals[ai]
            ai += 1
            queues.setdefault(f.queue, deque()).append(f)

        # 到达切换点：此后各方案门控表不同，必须分叉
        if now >= horizon_ns:
            return _fork("reach_horizon")

        heads = [(q, dq[0]) for q, dq in queues.items() if dq]
        if not heads:
            if ai < n:
                nxt_arrival = arrivals[ai].arrival_ns
                if nxt_arrival >= horizon_ns:
                    now = horizon_ns  # 下个事件已是切换点之后
                    return _fork("reach_horizon")
                now = nxt_arrival
                continue
            break  # 帧已全部发完，无分歧

        best_q: Optional[int] = None
        starts: dict[int, int] = {}
        for q, f in heads:
            # 只有"本可跨过切换点"的帧才可能与基线动作不一致；其余情形
            # 截断前后看到的开窗完全相同，无需重复演练。先于截断适配判断：
            # 跨界帧在截断表下必返回 None，会被误判成 truncated_no_fit。
            if now + f.tx_ns > horizon_ns:
                s_untruncated = next_fit_start(old, old_anchor_ns, q, now, f.tx_ns)
                stats.prefix_recheck_calls += 1
                if s_untruncated == now:
                    # 基线此刻就发（区间跨过切换点）；候选不能跨切换点，
                    # 必须在切换点重判各个队头。
                    return _fork("head_straddles_horizon")

            # 共享段：旧表窗口在 horizon_ns 处截断，每队头只适配一次
            s = next_fit_start(old, old_anchor_ns, q, now, f.tx_ns, limit_ns=horizon_ns)
            stats.fit_calls += 1
            if s is None:
                # 截断旧表下切换前发不完、且基线此刻也不会立即发它：
                # 基线（不截断）与各候选（各自换表）结论可能不同，重判队头。
                return _fork("truncated_no_fit")
            starts[q] = s
            if s == now and (best_q is None or q > best_q):
                best_q = q

        if best_q is not None:
            f = queues[best_q].popleft()
            # 能走到这里说明 now+tx <= horizon_ns（截断适配返回 now 的前提），
            # 该动作对基线与所有候选完全一致。
            start, end = now, now + f.tx_ns
            shared_sent.append(SentInterval(f.frame_id, best_q, start, end, "old"))
            now = end
            remaining -= 1
            stats.tx_events += 1
            continue

        # 无人能立刻发：推进到最近事件。starts 中的起点均为 horizon 之前的
        # 适配窗口（截断与不截断结论相同），推进动作各方案一致。
        nxt = min(starts.values())
        if ai < n:
            nxt = min(nxt, arrivals[ai].arrival_ns)
        if nxt >= horizon_ns:
            now = horizon_ns
            return _fork("reach_horizon")
        now = nxt

    # 全部帧在切换点之前发完：无分歧，快照即终态
    return PrefixResult(
        diverged=False,
        reason=None,
        snapshot=SimSnapshot(arrivals, ai, queues, now, remaining),
        shared_sent=shared_sent,
    )


def resume_simulation(
    snapshot: SimSnapshot,
    old: GclSpec,
    old_anchor_ns: int,
    new: Optional[GclSpec],
    switch_ns: Optional[int],
    stats: SimStats,
) -> SuffixResult:
    """从共享前缀的分叉快照按本方案自己的新旧表续演。

    switch_ns=None 为沿用旧表基线；否则旧表在 switch_ns 处截断、新表从
    switch_ns 起循环。快照已是终态（帧全部发完）时直接返回，不计续演。
    """
    if snapshot.remaining == 0:
        return SuffixResult(terminal="drained", sent=[], blocked=None, snapshot=snapshot)
    stats.forks += 1
    return _run_engine(snapshot, old, old_anchor_ns, new, switch_ns, stats)


def assemble_result(
    frames: list[SimFrame],
    prefix: PrefixResult,
    suffix: SuffixResult,
) -> SimResult:
    """合并共享前缀与某方案的续演段，产出与单次独立演练同构的 SimResult。"""
    sent = prefix.shared_sent + suffix.sent
    return _finalize(frames, sent, suffix.blocked)
