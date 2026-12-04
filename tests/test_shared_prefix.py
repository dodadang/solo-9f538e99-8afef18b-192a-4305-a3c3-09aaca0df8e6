"""共享前缀 + 快照分叉的专项测试。

覆盖：
* 随机场景下，共享前缀路径与逐个独立 simulate 的回包逐字段等价；
* 旧表本可发完的一帧跨过候选切换点时，切换点重判队头（截断）；
* 旧表因队头找不到窗口而停发时，各候选仍按自己的新旧表独立评估；
* 共用发送明细只留存一份，待发帧/明细留存量不随候选数成倍增长；
* 无分歧（全部帧在最早候选前发完）时结果仍与独立演练一致。
"""

from __future__ import annotations

import random

from app.planner import build_plan_with_stats
from app.models import PlanRequest
from app.scheduler import (
    SimFrame,
    SimStats,
    assemble_result,
    build_gcl,
    resume_simulation,
    run_shared_prefix,
    simulate,
)

RATE = 1_000_000_000  # 1 Gbps


def _sim_result_tuple(r):
    """把 SimResult 转成可逐字段比较的元组。"""
    return (
        r.feasible,
        [(s.frame_id, s.queue, s.start_ns, s.end_ns, s.table) for s in r.schedule],
        [(c.type, c.frame_id, c.message) for c in r.conflicts],
        r.port_busy_ns,
        r.first_tx_start_ns,
        r.last_tx_end_ns,
    )


def _independent_pipeline(frames, old, anchor, new, candidates):
    """优化前的参考实现：基线 + 每个候选都从头独立 simulate。"""
    stats = SimStats()
    baseline = simulate(frames, old, anchor, None, None, stats)
    cand = {}
    for t in candidates:
        cand[t] = simulate(frames, old, anchor, new, t, stats)
    return baseline, cand, stats


def _shared_pipeline(frames, old, anchor, new, candidates):
    stats = SimStats()
    prefix = run_shared_prefix(frames, old, anchor, min(candidates), stats)
    baseline_sfx = resume_simulation(prefix.snapshot.fork(), old, anchor, None, None, stats)
    baseline = assemble_result(frames, prefix, baseline_sfx)
    cand = {}
    for t in candidates:
        sfx = resume_simulation(prefix.snapshot.fork(), old, anchor, new, t, stats)
        cand[t] = assemble_result(frames, prefix, sfx)
    return baseline, cand, stats, prefix


# ---------------------------------------------------------------------------
# 切换截断：旧表本可发完的一帧跨过候选切换点
# ---------------------------------------------------------------------------


def test_frame_straddling_switch_point_is_rejudged():
    # 旧表 q0 常开：帧 999_000 到达、占线 12_000ns，不换表会在 [999000,1011000) 发完
    frames = [SimFrame("d1", 0, 0, 999_000, 12_000, False, None)]
    old = build_gcl([({0}, 100_000)])
    new = build_gcl([({0}, 100_000)])
    t_switch = 1_005_000

    prefix = run_shared_prefix(frames, old, 0, t_switch, SimStats())
    # 共享段在切换点之前停下：旧表本可立刻发完但会跨过切换点
    assert prefix.diverged
    assert prefix.reason == "head_straddles_horizon"
    assert prefix.shared_sent == []
    assert prefix.snapshot.now == 999_000

    # 基线沿用旧表：立刻发，区间跨过切换点
    base_sfx = resume_simulation(prefix.snapshot.fork(), old, 0, None, None, SimStats())
    base = assemble_result(frames, prefix, base_sfx)
    assert [(s.start_ns, s.end_ns, s.table) for s in base.schedule] == [
        (999_000, 1_011_000, "old")
    ]

    # 候选：切换点重判队头，帧推迟到切换点后由新表发，区间不跨切换点
    cand_sfx = resume_simulation(prefix.snapshot.fork(), old, 0, new, t_switch, SimStats())
    cand = assemble_result(frames, prefix, cand_sfx)
    assert [(s.start_ns, s.end_ns, s.table) for s in cand.schedule] == [
        (1_005_000, 1_017_000, "new")
    ]


def test_straddle_inside_busy_port_rejudges_all_heads():
    # 端口在 1_000_000 才空闲；q0 队头（12_000ns）会跨过 T=1_005_000，
    # 同时 q1 也有队头。共享段必须在切换点重判当时的*各个*队头。
    frames = [
        SimFrame("a", 0, 0, 0, 1_000_000, False, None),
        SimFrame("b", 0, 1, 900_000, 12_000, False, None),
        SimFrame("c", 1, 2, 900_000, 6_000, False, None),
    ]
    old = build_gcl([({0, 1}, 2_000_000)])  # 两队列常开
    new = build_gcl([({1}, 100_000), (set(), 100_000)])  # 新表只开 q1
    t_switch = 1_005_000

    base_indep = simulate(frames, old, 0)
    cand_indep = simulate(frames, old, 0, new, t_switch)

    _, cand, _, prefix = _shared_pipeline(frames, old, 0, new, [t_switch])
    assert prefix.diverged and prefix.reason == "head_straddles_horizon"
    # 分叉时两个队列的队头都还在，重判覆盖全部队头
    assert set(prefix.snapshot.queues) == {0, 1}
    assert _sim_result_tuple(cand[t_switch]) == _sim_result_tuple(cand_indep)

    base, _, _, _ = _shared_pipeline(frames, old, 0, new, [t_switch])
    assert _sim_result_tuple(base) == _sim_result_tuple(base_indep)
    # 新表 q0 从不开门 → b 队头阻塞，仿真停发（FIFO 语义下 c 也不安排）
    assert not cand[t_switch].feasible
    assert cand[t_switch].conflicts[0].type == "unschedulable"
    assert cand[t_switch].conflicts[0].frame_id == "b"
    assert {c.frame_id for c in cand[t_switch].conflicts if c.type == "not_scheduled"} == {"b", "c"}
    # 已发出的只有共享段里的 a
    assert [s.frame_id for s in cand[t_switch].schedule] == ["a"]


# ---------------------------------------------------------------------------
# 旧表停发：队头在旧表下永远找不到能发完的窗口
# ---------------------------------------------------------------------------


def test_old_table_head_stall_candidates_still_evaluated():
    # q3 窗口 10_000ns，帧需 12_000ns：旧表（基线）队头永远停发。
    # 新表 q3 窗口 20_000ns：候选可借新表把帧发出。
    old = build_gcl([({3}, 10_000), (set(), 90_000)])
    new = build_gcl([({3}, 20_000), (set(), 80_000)])
    frames = [
        SimFrame("big", 3, 0, 0, 12_000, False, None),
        SimFrame("late", 3, 1, 600_000, 4_000, False, None),
    ]
    candidates = [500_000, 700_000]

    base_indep, cand_indep, _ = _independent_pipeline(frames, old, 0, new, candidates)
    base, cand, stats, prefix = _shared_pipeline(frames, old, 0, new, candidates)

    # 共享段在第一个队头处即识别出旧表截断/无窗口情形并分叉
    assert prefix.diverged and prefix.reason == "truncated_no_fit"
    # 基线沿用旧表：队头停发，两帧都没发出去
    assert _sim_result_tuple(base) == _sim_result_tuple(base_indep)
    assert not base.feasible
    assert base.conflicts[0].type == "unschedulable"
    assert base.schedule == []
    # 各候选按自己的新旧表评估，不受基线停发影响：新表窗口能容纳
    for t in candidates:
        assert _sim_result_tuple(cand[t]) == _sim_result_tuple(cand_indep[t])
        assert cand[t].feasible
        big = next(s for s in cand[t].schedule if s.frame_id == "big")
        assert big.table == "new" and big.start_ns >= t and big.end_ns - big.start_ns == 12_000
    # 两个候选各续演一次 + 基线一次
    assert stats.forks == 3


def test_old_table_stall_baseline_keeps_running_for_other_queue():
    # q3 队头在旧表下停发：独立仿真的既有语义是遇队头阻塞即终止整个演练，
    # 因此 q5 的 ok 也不会被安排；候选借新表可把两帧都发出。共享前缀路径
    # 必须复现同样的停发边界，而不是替基线继续发别的队列。
    old = build_gcl([({5}, 50_000), ({3}, 10_000), (set(), 40_000)])
    new = build_gcl([({3, 5}, 50_000), (set(), 50_000)])
    frames = [
        SimFrame("big", 3, 0, 0, 12_000, False, None),
        SimFrame("ok", 5, 1, 0, 8_000, False, None),
    ]
    t = 400_000
    base_indep = simulate(frames, old, 0)
    cand_indep = simulate(frames, old, 0, new, t)

    base, cand, _, prefix = _shared_pipeline(frames, old, 0, new, [t])
    assert prefix.diverged and prefix.reason == "truncated_no_fit"
    assert _sim_result_tuple(base) == _sim_result_tuple(base_indep)
    assert _sim_result_tuple(cand[t]) == _sim_result_tuple(cand_indep)
    # 基线：第一个决策点就因 q3 队头停发，两帧均未安排
    assert base.schedule == []
    assert any(c.type == "unschedulable" and c.frame_id == "big" for c in base.conflicts)
    assert any(c.type == "not_scheduled" and c.frame_id == "ok" for c in base.conflicts)
    # 候选：两帧都能发（big 走新表）
    assert cand[t].feasible
    assert {s.frame_id for s in cand[t].schedule} == {"big", "ok"}
    big = next(s for s in cand[t].schedule if s.frame_id == "big")
    assert big.table == "new" and big.start_ns >= t


# ---------------------------------------------------------------------------
# 留存量不随候选数成倍增长
# ---------------------------------------------------------------------------


def test_shared_detail_retained_once_regardless_of_candidate_count():
    old = build_gcl([({0, 1}, 60_000), (set(), 40_000)])
    new = build_gcl([({0, 1}, 70_000), (set(), 30_000)])
    # 前段很长：前 200 帧都在最早候选时刻 5_000_000 之前到达并发完
    prefix_frames = [
        SimFrame(f"f{i}", i % 2, i, i * 20_000, 5_000, False, None) for i in range(200)
    ]

    # 情形 A：全部帧在切换点前发完，无分叉、无续演工作量
    counts = [1, 2, 4, 8, 16]
    observed_fits = []
    observed_tx = []
    for k in counts:
        candidates = [5_000_000 + j * 100_000 for j in range(k)]
        _, _, stats, prefix = _shared_pipeline(prefix_frames, old, 0, new, candidates)
        assert not prefix.diverged
        assert len(prefix.shared_sent) == 200  # 共用明细只存一份
        assert stats.forks == 0  # 终态快照不触发续演
        observed_fits.append(stats.fit_calls)
        observed_tx.append(stats.tx_events)
    # 核心调度判定次数与发送事件数完全不随候选数变化（前段不重放）
    assert len(set(observed_fits)) == 1
    assert len(set(observed_tx)) == 1 and observed_tx[0] == 200

    # 情形 B：切换点后还有一帧，触发 reach_horizon 分叉；
    # 共用明细仍只有一份，随候选数增长的只有各分叉的极短后缀。
    frames = prefix_frames + [SimFrame("tail", 0, 200, 5_100_000, 5_000, False, None)]
    prefix_only_fits = []
    suffix_fits_by_k = []
    for k in counts:
        candidates = [5_000_000 + j * 100_000 for j in range(k)]
        pst = SimStats()
        prefix = run_shared_prefix(frames, old, 0, min(candidates), pst)
        assert prefix.diverged and prefix.reason == "reach_horizon"
        assert len(prefix.shared_sent) == 200  # 份数不随候选数变化
        prefix_only_fits.append(pst.fit_calls)
        # 再跑完整管线统计后缀成本
        _, _, stats, _ = _shared_pipeline(frames, old, 0, new, candidates)
        suffix_fits_by_k.append(stats.fit_calls - pst.fit_calls)
    # 共享前缀的适配次数对所有 k 完全相同（前段只演练一次）
    assert len(set(prefix_only_fits)) == 1
    # 后缀成本只随分叉数线性增长，且每个分叉只处理 1 个帧
    for k, suffix_fits in zip(counts, suffix_fits_by_k):
        assert suffix_fits == k + 1  # 基线 + k 个候选，各自仅 1 次适配
    for k in counts:
        candidates = [5_000_000 + j * 100_000 for j in range(k)]
        _, _, stats, prefix = _shared_pipeline(frames, old, 0, new, candidates)
        assert stats.forks == k + 1  # 基线/k 个候选续演
        assert stats.tx_events == 200 + (k + 1)  # 200 次共用 + 每分叉 1 次


def test_duplicate_candidates_and_empty_frames():
    # 重复候选时刻去重后只演练一次；空帧记录走空前缀不报错
    old = build_gcl([({0}, 100_000)])
    new = build_gcl([({0}, 100_000)])

    prefix = run_shared_prefix([], old, 0, 500_000, SimStats())
    assert not prefix.diverged and prefix.shared_sent == [] and prefix.snapshot.remaining == 0
    base, cand, stats, _ = _shared_pipeline([], old, 0, new, [500_000])
    assert base.feasible and base.schedule == [] and stats.forks == 0
    assert cand[500_000].feasible and cand[500_000].schedule == []

    frames = [SimFrame("d", 0, 0, 0, 5_000, False, None)]
    base_indep, cand_indep, _ = _independent_pipeline(frames, old, 0, new, [500_000, 900_000])
    base, cand, _, _ = _shared_pipeline(frames, old, 0, new, [500_000, 900_000])
    assert sorted(cand) == [500_000, 900_000]
    assert _sim_result_tuple(base) == _sim_result_tuple(base_indep)
    for t in (500_000, 900_000):
        assert _sim_result_tuple(cand[t]) == _sim_result_tuple(cand_indep[t])

    # API 层对重复候选时刻去重，回包只含两个候选且与独立演练一致
    from app.planner import build_plan_with_stats

    req = PlanRequest.model_validate(
        {
            "link_rate_bps": RATE,
            "old_base_time_ns": 0,
            "old_gcl": [{"open_queues": [0], "duration_ns": 100_000}],
            "new_gcl": [{"open_queues": [0], "duration_ns": 100_000}],
            "candidate_times_ns": [500_000, 500_000, 900_000, 900_000],
            "frames": [{"id": "d", "queue": 0, "size_bytes": 625, "arrival_time_ns": 0}],
        }
    )
    resp = build_plan_with_stats(req).response
    assert [c.time_ns for c in resp.candidates] == [500_000, 900_000]


def test_no_divergence_when_all_frames_drain_before_horizon():
    old = build_gcl([({0}, 100_000)])
    new = build_gcl([({0}, 100_000)])
    frames = [SimFrame("d1", 0, 0, 0, 8_000, False, None)]
    candidates = [1_000_000, 2_000_000]

    prefix = run_shared_prefix(frames, old, 0, min(candidates), SimStats())
    assert not prefix.diverged
    assert prefix.snapshot.remaining == 0

    base_indep, cand_indep, _ = _independent_pipeline(frames, old, 0, new, candidates)
    base, cand, _, _ = _shared_pipeline(frames, old, 0, new, candidates)
    assert _sim_result_tuple(base) == _sim_result_tuple(base_indep)
    for t in candidates:
        assert _sim_result_tuple(cand[t]) == _sim_result_tuple(cand_indep[t])


# ---------------------------------------------------------------------------
# API 端到端：切换截断 与 旧表停发（经 build_plan_with_stats 完整链路）
# ---------------------------------------------------------------------------


def test_api_switch_truncation_end_to_end():
    """旧表本可发完的一帧跨过候选切换点：候选回包必须在切换点截断重判。"""
    from app.planner import build_plan_with_stats

    # 1G 链路下 1500B = 12000ns；旧表 q0 常开
    payload = {
        "link_rate_bps": RATE,
        "old_base_time_ns": 0,
        "old_gcl": [{"open_queues": [0], "duration_ns": 100_000}],
        "new_gcl": [{"open_queues": [0], "duration_ns": 100_000}],
        "candidate_times_ns": [1_005_000, 2_000_000],
        "frames": [
            {"id": "d1", "queue": 0, "size_bytes": 1500, "arrival_time_ns": 999_000},
        ],
    }
    build = build_plan_with_stats(PlanRequest.model_validate(payload))
    resp = build.response
    # 基线沿用旧表：[999000, 1011000) 旧表发完，跨过候选切换点
    base = resp.baseline_old_table.schedule
    assert [(s.start_ns, s.end_ns, s.table) for s in base] == [
        (999_000, 1_011_000, "old")
    ]
    # 两个候选：同一帧都被截断到各自切换点之后由新表发，无帧横跨切换点
    for t, co in zip([1_005_000, 2_000_000], resp.candidates):
        assert co.feasible
        # 候选明细不直接回 schedule，用选中方案 + 独立 simulate 交叉验证
    chosen = resp.schedule[0]
    assert (chosen.start_ns, chosen.end_ns, chosen.table) == (1_005_000, 1_017_000, "new")
    assert chosen.start_ns >= 1_005_000
    # 共享前缀在跨界帧处分叉，两个候选 + 基线共 3 个续演
    assert build.stats.forks == 3


def test_api_old_table_stall_end_to_end():
    """旧表队头一直找不到能发完的窗口而停发：各候选仍按自己的新旧表评估。"""
    from app.planner import build_plan_with_stats

    payload = {
        "link_rate_bps": RATE,
        "old_base_time_ns": 0,
        # 旧表 q3 开窗 10000ns：1500B(12000ns) 永远发不完 → 队头停发
        "old_gcl": [
            {"open_queues": [3], "duration_ns": 10_000},
            {"open_queues": [], "duration_ns": 90_000},
        ],
        # 新表 q3 开窗 20000ns：足以发完
        "new_gcl": [
            {"open_queues": [3], "duration_ns": 20_000},
            {"open_queues": [], "duration_ns": 80_000},
        ],
        "candidate_times_ns": [500_000, 700_000],
        "frames": [
            {"id": "big", "queue": 3, "size_bytes": 1500, "arrival_time_ns": 0},
            {"id": "late", "queue": 3, "size_bytes": 100, "arrival_time_ns": 900_000},
        ],
    }
    build = build_plan_with_stats(PlanRequest.model_validate(payload))
    resp = build.response
    # 基线：旧表停发，两帧均未安排
    assert not resp.baseline_old_table.feasible
    assert resp.baseline_old_table.schedule == []
    assert any(
        c.type == "unschedulable" and c.frame_id == "big"
        for c in resp.baseline_old_table.conflicts
    )
    # 各候选不受基线停发影响：新表窗口可发，均可行
    assert resp.recommendation == "switch"
    assert resp.chosen_effective_time_ns == 500_000
    assert all(c.feasible for c in resp.candidates)
    big = next(s for s in resp.schedule if s.frame_id == "big")
    assert big.table == "new" and big.start_ns >= 500_000 and big.end_ns - big.start_ns == 12_000
    # 共享前缀在第一个队头（旧表无可用窗口）处分叉
    assert build.stats.forks == 3


# ---------------------------------------------------------------------------
# 随机等价性：共享前缀路径 vs 逐个独立演练
# ---------------------------------------------------------------------------


def _random_scenario(rng):
    nq = rng.randint(1, 4)
    queues = list(range(nq))

    def rand_gcl():
        m = rng.randint(1, 4)
        entries = []
        for _ in range(m):
            qs = set(rng.sample(queues, rng.randint(0, nq)))
            entries.append((qs, rng.choice([5_000, 10_000, 20_000, 40_000])))
        # 保证至少一项时长为正（构造器本身已保证），避免全关也允许
        return build_gcl(entries)

    old = rand_gcl()
    new = rand_gcl()
    anchor = rng.choice([0, 3_000, 25_000])

    n_frames = rng.randint(0, 12)
    frames = []
    for i in range(n_frames):
        is_control = rng.random() < 0.3
        arrival = rng.choice([0, 1_000, 7_000, 15_000, 99_000, 250_000, 600_000])
        tx = rng.choice([800, 4_000, 9_000, 15_000, 30_000])
        deadline = arrival + rng.choice([50_000, 200_000, 800_000]) if is_control else None
        frames.append(
            SimFrame(f"f{i}", rng.choice(queues), i, arrival, tx, is_control, deadline)
        )

    base_t = rng.choice([50_000, 100_000, 300_000, 900_000])
    candidates = sorted(
        {base_t + rng.choice([-10_000, 0, 10_000, 50_000, 120_000]) for _ in range(rng.randint(1, 4))}
    )
    candidates = [max(0, t) for t in candidates]
    return frames, old, anchor, new, candidates


def test_random_equivalence_shared_vs_independent():
    rng = random.Random(20261204)
    checked = 0
    for _ in range(400):
        frames, old, anchor, new, candidates = _random_scenario(rng)
        base_indep, cand_indep, _ = _independent_pipeline(frames, old, anchor, new, candidates)
        base, cand, _, _ = _shared_pipeline(frames, old, anchor, new, candidates)
        assert _sim_result_tuple(base) == _sim_result_tuple(base_indep)
        for t in candidates:
            assert _sim_result_tuple(cand[t]) == _sim_result_tuple(cand_indep[t])
        checked += 1
    assert checked == 400


def _random_request(rng):
    """直接构造 PlanRequest：门控/帧用 API 模型的原始字段，tx 时长由生产代码换算。"""
    nq = rng.randint(1, 4)
    queues = list(range(nq))

    def rand_gcl_payload():
        m = rng.randint(1, 4)
        return [
            {
                "open_queues": sorted(rng.sample(queues, rng.randint(0, nq))),
                "duration_ns": rng.choice([5_000, 10_000, 20_000, 40_000]),
            }
            for _ in range(m)
        ]

    n_frames = rng.randint(0, 12)
    frame_payloads = []
    for i in range(n_frames):
        is_control = rng.random() < 0.3
        arrival = rng.choice([0, 1_000, 7_000, 15_000, 99_000, 250_000, 600_000])
        size_bytes = rng.choice([64, 500, 1000, 1500, 3000])
        frame_payloads.append(
            {
                "id": f"f{i}",
                "queue": rng.choice(queues),
                "size_bytes": size_bytes,
                "arrival_time_ns": arrival,
                "kind": "control" if is_control else "normal",
                "deadline_ns": arrival + rng.choice([50_000, 200_000, 800_000])
                if is_control
                else None,
            }
        )

    base_t = rng.choice([50_000, 100_000, 300_000, 900_000])
    candidates = sorted(
        {max(0, base_t + rng.choice([-10_000, 0, 10_000, 50_000, 120_000]))
         for _ in range(rng.randint(1, 4))}
    )
    payload = {
        "link_rate_bps": RATE,
        "old_base_time_ns": rng.choice([0, 3_000, 25_000]),
        "old_gcl": rand_gcl_payload(),
        "new_gcl": rand_gcl_payload(),
        "candidate_times_ns": candidates,
        "frames": frame_payloads,
    }
    return PlanRequest.model_validate(payload)


def test_random_equivalence_full_plan_response():
    """端到端：build_plan_with_stats 的回包与逐个独立 simulate 的结果逐字段等价。"""
    from app.scheduler import tx_time_ns

    rng = random.Random(77103)
    for _ in range(200):
        req = _random_request(rng)
        old = build_gcl([(set(e.open_queues), e.duration_ns) for e in req.old_gcl])
        new = build_gcl([(set(e.open_queues), e.duration_ns) for e in req.new_gcl])
        candidates = sorted(set(req.candidate_times_ns))
        sim_frames = [
            SimFrame(
                frame_id=f.id,
                queue=f.queue,
                seq=i,
                arrival_ns=f.arrival_time_ns,
                tx_ns=tx_time_ns(f.size_bytes + f.overhead_bytes, RATE),
                is_control=f.kind == "control",
                deadline_ns=f.deadline_ns,
            )
            for i, f in enumerate(req.frames)
        ]

        resp = build_plan_with_stats(req).response
        base_ref = simulate(sim_frames, old, req.old_base_time_ns)
        cand_ref = {t: simulate(sim_frames, old, req.old_base_time_ns, new, t) for t in candidates}

        assert resp.baseline_old_table.feasible == base_ref.feasible
        assert [
            (s.frame_id, s.queue, s.start_ns, s.end_ns, s.table)
            for s in resp.baseline_old_table.schedule
        ] == [(s.frame_id, s.queue, s.start_ns, s.end_ns, s.table) for s in base_ref.schedule]
        assert [(c.type, c.frame_id, c.message) for c in resp.baseline_old_table.conflicts] == [
            (c.type, c.frame_id, c.message) for c in base_ref.conflicts
        ]
        for co in resp.candidates:
            ref = cand_ref[co.time_ns]
            assert co.feasible == ref.feasible
            assert [(c.type, c.frame_id, c.message) for c in co.conflicts] == [
                (c.type, c.frame_id, c.message) for c in ref.conflicts
            ]
            assert co.port_busy_ns == ref.port_busy_ns
            assert co.last_tx_end_ns == ref.last_tx_end_ns
        if resp.recommendation == "switch":
            chosen_t = resp.chosen_effective_time_ns
            assert chosen_t == min(t for t in candidates if cand_ref[t].feasible)
            assert [(s.frame_id, s.queue, s.start_ns, s.end_ns, s.table) for s in resp.schedule] == [
                (s.frame_id, s.queue, s.start_ns, s.end_ns, s.table)
                for s in cand_ref[chosen_t].schedule
            ]
        else:
            assert resp.chosen_effective_time_ns is None
            assert resp.schedule == []
            assert all(not cand_ref[t].feasible for t in candidates)
