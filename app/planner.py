"""把请求模型转换为仿真输入，评估候选生效时刻并给出结论。"""

from __future__ import annotations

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
    build_gcl,
    simulate,
    tx_time_ns,
)


def _to_sim_result_out(r: SimResult) -> tuple[list[SentIntervalOut], list[ConflictOut]]:
    schedule = [
        SentIntervalOut(
            frame_id=s.frame_id, queue=s.queue, start_ns=s.start_ns, end_ns=s.end_ns, table=s.table
        )
        for s in r.schedule
    ]
    conflicts = [ConflictOut(type=c.type, frame_id=c.frame_id, message=c.message) for c in r.conflicts]
    return schedule, conflicts


def build_plan(req: PlanRequest) -> PlanResponse:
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

    # 逐候选仿真（按时刻升序，选最早可行者）
    candidate_outs: list[CandidateOut] = []
    chosen: int | None = None
    chosen_result: SimResult | None = None
    for t in sorted(set(req.candidate_times_ns)):
        r = simulate(frames, old, req.old_base_time_ns, new, t)
        candidate_outs.append(
            CandidateOut(
                time_ns=t,
                feasible=r.feasible,
                conflicts=[ConflictOut(type=c.type, frame_id=c.frame_id, message=c.message) for c in r.conflicts],
                port_busy_ns=r.port_busy_ns,
                last_tx_end_ns=r.last_tx_end_ns,
            )
        )
        if chosen is None and r.feasible:
            chosen, chosen_result = t, r

    # 基线：沿用旧表，永不换表
    baseline = simulate(frames, old, req.old_base_time_ns)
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
        return PlanResponse(
            recommendation="switch",
            chosen_effective_time_ns=chosen,
            schedule=schedule,
            candidates=candidate_outs,
            baseline_old_table=baseline_out,
            notes=notes,
        )

    notes.append("所有候选生效时刻均不可行，建议沿用旧表；冲突明细见各候选的 conflicts。")
    if baseline.feasible:
        notes.append("沿用旧表时全部控制帧可按时发完，维持旧表不会引入新冲突。")
    else:
        notes.append("警告：沿用旧表同样存在冲突（见 baseline_old_table.conflicts），"
                     "需调整门控表或帧计划后重新演练。")
    return PlanResponse(
        recommendation="keep_old_table",
        chosen_effective_time_ns=None,
        schedule=[],
        candidates=candidate_outs,
        baseline_old_table=baseline_out,
        notes=notes,
    )
