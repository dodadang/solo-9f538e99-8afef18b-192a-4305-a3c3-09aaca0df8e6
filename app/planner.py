"""把请求模型转换为仿真输入，评估候选生效时刻并给出结论。

多候选演练采用"共享前缀 + 快照分叉"：所有候选与沿用旧表的基线共用
最早候选时刻之前不受切换影响的发帧前段（只演练一次、发送明细只留存
一份），到达分歧点后再按各方案自己的新旧表从同一快照分叉续演。
"""

from __future__ import annotations

from dataclasses import dataclass

from .models import (
    BaselineOut,
    CandidateOut,
    ConflictOut,
    PlanRequest,
    PlanResponse,
    SentIntervalOut,
)
from .scheduler import (
    SimFrame,
    SimResult,
    SimStats,
    assemble_result,
    build_gcl,
    resume_simulation,
    run_shared_prefix,
    tx_time_ns,
)


@dataclass
class PlanBuild:
    response: PlanResponse
    stats: SimStats


def _to_sim_result_out(r: SimResult) -> tuple[list[SentIntervalOut], list[ConflictOut]]:
    schedule = [
        SentIntervalOut(
            frame_id=s.frame_id, queue=s.queue, start_ns=s.start_ns, end_ns=s.end_ns, table=s.table
        )
        for s in r.schedule
    ]
    conflicts = [ConflictOut(type=c.type, frame_id=c.frame_id, message=c.message) for c in r.conflicts]
    return schedule, conflicts


def build_plan_with_stats(req: PlanRequest) -> PlanBuild:
    old = build_gcl([(set(e.open_queues), e.duration_ns) for e in req.old_gcl])
    new = build_gcl([(set(e.open_queues), e.duration_ns) for e in req.new_gcl])

    frames = [
        SimFrame(
            frame_id=f.id,
            queue=f.queue,
            seq=i,
            arrival_ns=f.arrival_time_ns,
            tx_ns=tx_time_ns(f.size_bytes + f.overhead_bytes, req.link_rate_bps),
            is_control=f.kind == "control",
            deadline_ns=f.deadline_ns,
        )
        for i, f in enumerate(req.frames)
    ]

    notes: list[str] = [
        "调度假设：单出口同一时刻只发一帧；队列内严格 FIFO；多队列同时可发时队列号大者优先"
        "（802.1Q 严格优先级）；调度器不会安排跨越生效时刻的帧，因此切换瞬间出口必然空闲。"
    ]

    candidates = sorted(set(req.candidate_times_ns))
    stats = SimStats()

    # 1) 共享前缀：最早候选时刻之前的发帧过程只演练一次，发送明细只存一份
    t_min = candidates[0]
    prefix = run_shared_prefix(frames, old, req.old_base_time_ns, t_min, stats)
    notes.append(
        f"共享前段演练至 {t_min}ns：{len(prefix.shared_sent)} 个发送区间只演练并留存一次，"
        f"不随候选数增长；"
        + (
            f"在 {prefix.snapshot.now}ns 因 {prefix.reason} 分叉，各方案从同一快照续演。"
            if prefix.diverged
            else "全部帧在最早候选时刻前发完，无需分叉。"
        )
    )

    # 2) 基线：沿用旧表，永不换表（从同一快照续演，含旧表队头停发的重判）
    baseline_suffix = resume_simulation(
        prefix.snapshot.fork(), old, req.old_base_time_ns, None, None, stats
    )
    baseline = assemble_result(frames, prefix, baseline_suffix)

    # 3) 各候选：从同一快照按自己的新旧表续演（候选间彼此独立的快照副本）
    candidate_outs: list[CandidateOut] = []
    chosen: int | None = None
    chosen_result: SimResult | None = None
    candidate_results: dict[int, SimResult] = {}
    for t in candidates:
        suffix = resume_simulation(
            prefix.snapshot.fork(), old, req.old_base_time_ns, new, t, stats
        )
        r = assemble_result(frames, prefix, suffix)
        candidate_results[t] = r
        candidate_outs.append(
            CandidateOut(
                time_ns=t,
                feasible=r.feasible,
                conflicts=[
                    ConflictOut(type=c.type, frame_id=c.frame_id, message=c.message)
                    for c in r.conflicts
                ],
                port_busy_ns=r.port_busy_ns,
                last_tx_end_ns=r.last_tx_end_ns,
            )
        )
        if chosen is None and r.feasible:
            chosen, chosen_result = t, r

    baseline_schedule, baseline_conflicts = _to_sim_result_out(baseline)
    baseline_out = BaselineOut(
        feasible=baseline.feasible,
        conflicts=baseline_conflicts,
        schedule=baseline_schedule,
        port_busy_ns=baseline.port_busy_ns,
        last_tx_end_ns=baseline.last_tx_end_ns,
    )

    if chosen is not None:
        assert chosen_result is not None
        schedule, _ = _to_sim_result_out(chosen_result)
        notes.append(f"已选择最早可行的生效时刻 {chosen}ns；该时刻出口空闲，可直接切表。")
        if not baseline.feasible:
            notes.append("注意：沿用旧表本身也存在冲突，换表是必要的。")
        return PlanBuild(
            PlanResponse(
                recommendation="switch",
                chosen_effective_time_ns=chosen,
                schedule=schedule,
                candidates=candidate_outs,
                baseline_old_table=baseline_out,
                notes=notes,
            ),
            stats,
        )

    notes.append("所有候选生效时刻均不可行，建议沿用旧表；冲突明细见各候选的 conflicts。")
    if baseline.feasible:
        notes.append("沿用旧表时全部控制帧可按时发完，维持旧表不会引入新冲突。")
    else:
        notes.append("警告：沿用旧表同样存在冲突（见 baseline_old_table.conflicts），"
                     "需调整门控表或帧计划后重新演练。")
    return PlanBuild(
        PlanResponse(
            recommendation="keep_old_table",
            chosen_effective_time_ns=None,
            schedule=[],
            candidates=candidate_outs,
            baseline_old_table=baseline_out,
            notes=notes,
        ),
        stats,
    )


def build_plan(req: PlanRequest) -> PlanResponse:
    return build_plan_with_stats(req).response
