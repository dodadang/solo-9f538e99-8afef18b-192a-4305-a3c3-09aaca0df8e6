"""调度器单元测试：用独立的门控状态函数交叉验证仿真输出的发送区间。"""

from __future__ import annotations

from app.models import PlanRequest
from app.planner import build_plan
from app.scheduler import build_gcl, next_fit_start, simulate, SimFrame, tx_time_ns

RATE = 1_000_000_000  # 1 Gbps


# ---------------------------------------------------------------------------
# 独立校验器（不依赖 scheduler 实现）
# ---------------------------------------------------------------------------


def gate_open_at(entries, anchor, q, t):
    """entries: [(open_set, duration)]；返回 t 时刻（左闭右开）q 队列门是否开。"""
    cycle = sum(d for _, d in entries)
    off = (t - anchor) % cycle
    acc = 0
    for qs, d in entries:
        if acc <= off < acc + d:
            return q in qs
        acc += d
    raise AssertionError("unreachable")


def open_run_end(entries, anchor, q, t):
    """t 时刻门开着的前提下，返回包含 t 的连续开门区间的结束时刻。"""
    assert gate_open_at(entries, anchor, q, t), f"t={t} 时队列 {q} 门未开"
    cycle = sum(d for _, d in entries)
    off = (t - anchor) % cycle
    acc = 0
    idx = None
    for i, (qs, d) in enumerate(entries):
        if acc <= off < acc + d:
            idx = i
            break
        acc += d
    assert idx is not None
    end_abs = (t - off) + acc + entries[idx][1]
    n = len(entries)
    j = (idx + 1) % n
    while q in entries[j][0]:
        end_abs += entries[j][1]
        j = (j + 1) % n
    return end_abs


def assert_schedule_valid(schedule, frames_by_id, old_entries, old_anchor, new_entries, switch_ns):
    """校验发送区间的通用不变量。"""
    assert len(schedule) == len(frames_by_id)
    assert len({s.frame_id for s in schedule}) == len(schedule), "同一帧被发了两次"

    ordered = sorted(schedule, key=lambda s: (s.start_ns, s.end_ns))
    for prev, cur in zip(ordered, ordered[1:]):
        assert cur.start_ns >= prev.end_ns, "单出口上两帧发送区间重叠"

    for s in schedule:
        f = frames_by_id[s.frame_id]
        expect_tx = tx_time_ns(f["size_bytes"] + f.get("overhead_bytes", 0), RATE)
        assert s.end_ns - s.start_ns == expect_tx, "占线时长与线上字节数不符"
        assert s.start_ns >= f["arrival_time_ns"], "帧在到达前就被发出"
        if s.table == "old":
            assert s.end_ns <= switch_ns, "旧表帧越过生效时刻"
            assert open_run_end(old_entries, old_anchor, s.queue, s.start_ns) >= s.end_ns
        else:
            assert s.start_ns >= switch_ns, "新表帧早于生效时刻"
            assert open_run_end(new_entries, switch_ns, s.queue, s.start_ns) >= s.end_ns
        if f.get("kind") == "control":
            assert s.end_ns <= f["deadline_ns"], "控制帧超时"

    # 队列内 FIFO：按发送顺序 == 按(到达, 输入序)顺序
    for q in {f["queue"] for f in frames_by_id.values()}:
        sent_order = [s.frame_id for s in ordered if s.queue == q]
        expect_order = [
            f["id"]
            for f in sorted(
                (f for f in frames_by_id.values() if f["queue"] == q),
                key=lambda f: (f["arrival_time_ns"], f["seq"]),
            )
        ]
        assert sent_order == expect_order, f"队列 {q} 发送顺序被打乱"


# ---------------------------------------------------------------------------
# 示例场景（与 /api/v1/example 相同）
# ---------------------------------------------------------------------------

OLD_ENTRIES = [({7}, 20_000), ({0, 1}, 60_000), (set(), 20_000)]
NEW_ENTRIES = [({0, 1}, 60_000), ({7}, 30_000), (set(), 10_000)]


def example_request() -> PlanRequest:
    return PlanRequest.model_validate(
        {
            "link_rate_bps": RATE,
            "old_base_time_ns": 0,
            "old_gcl": [
                {"open_queues": [7], "duration_ns": 20_000},
                {"open_queues": [0, 1], "duration_ns": 60_000},
                {"open_queues": [], "duration_ns": 20_000},
            ],
            "new_gcl": [
                {"open_queues": [0, 1], "duration_ns": 60_000},
                {"open_queues": [7], "duration_ns": 30_000},
                {"open_queues": [], "duration_ns": 10_000},
            ],
            "candidate_times_ns": [990_000, 1_000_000, 1_030_000],
            "frames": [
                {"id": "c1", "queue": 7, "size_bytes": 100, "arrival_time_ns": 0,
                 "kind": "control", "deadline_ns": 500_000},
                {"id": "d1", "queue": 0, "size_bytes": 1500, "arrival_time_ns": 0},
                {"id": "d2", "queue": 1, "size_bytes": 1500, "arrival_time_ns": 0},
                {"id": "c2", "queue": 7, "size_bytes": 64, "arrival_time_ns": 1_025_000,
                 "kind": "control", "deadline_ns": 1_080_000},
            ],
        }
    )


def test_example_picks_earliest_feasible_candidate():
    resp = build_plan(example_request())
    assert resp.recommendation == "switch"
    assert resp.chosen_effective_time_ns == 990_000

    by_t = {c.time_ns: c for c in resp.candidates}
    assert by_t[990_000].feasible
    assert by_t[1_000_000].feasible
    assert not by_t[1_030_000].feasible
    assert by_t[1_030_000].conflicts[0].type == "deadline_missed"
    assert by_t[1_030_000].conflicts[0].frame_id == "c2"

    # 沿用旧表也救不了 c2：旧表下一个 q7 窗口在 1_100_000，超过截止
    assert not resp.baseline_old_table.feasible
    assert any(c.frame_id == "c2" for c in resp.baseline_old_table.conflicts)

    frames_by_id = {
        f.id: {**f.model_dump(), "seq": i} for i, f in enumerate(example_request().frames)
    }
    assert_schedule_valid(resp.schedule, frames_by_id, OLD_ENTRIES, 0, NEW_ENTRIES, 990_000)
    # 切换点端口空闲
    assert all(not (s.start_ns < 990_000 < s.end_ns) for s in resp.schedule)
    # c2 在新表 q7 窗口 [1_050_000, 1_080_000) 内发完
    c2 = next(s for s in resp.schedule if s.frame_id == "c2")
    assert (c2.start_ns, c2.end_ns, c2.table) == (1_050_000, 1_050_000 + 512, "new")


def test_no_feasible_candidate_recommends_keep_old():
    payload = example_request().model_dump(mode="python")
    # 新表从不开 q7 的门 → c2 换表后无处可发
    payload["new_gcl"] = [
        {"open_queues": [0, 1], "duration_ns": 90_000},
        {"open_queues": [], "duration_ns": 10_000},
    ]
    payload["candidate_times_ns"] = [990_000, 1_000_000]
    # c2 截止放宽，让沿用旧表成为可行方案
    payload["frames"][3]["deadline_ns"] = 2_000_000
    resp = build_plan(PlanRequest.model_validate(payload))
    assert resp.recommendation == "keep_old_table"
    assert resp.chosen_effective_time_ns is None
    assert resp.schedule == []
    for c in resp.candidates:
        assert not c.feasible
        assert any(x.type == "unschedulable" and x.frame_id == "c2" for x in c.conflicts)
    assert resp.baseline_old_table.feasible, "旧表下 c2 应能在 1_100_000 的窗口发出"


def test_frame_larger_than_any_window_is_unschedulable():
    req = PlanRequest.model_validate(
        {
            "link_rate_bps": RATE,
            "old_base_time_ns": 0,
            "old_gcl": [{"open_queues": [3], "duration_ns": 10_000},
                        {"open_queues": [], "duration_ns": 90_000}],
            "new_gcl": [{"open_queues": [3], "duration_ns": 10_000},
                        {"open_queues": [], "duration_ns": 90_000}],
            "candidate_times_ns": [500_000],
            # 1500B @1G = 12_000ns > 10_000ns 窗口
            "frames": [{"id": "big", "queue": 3, "size_bytes": 1500, "arrival_time_ns": 0}],
        }
    )
    resp = build_plan(req)
    assert resp.recommendation == "keep_old_table"
    assert resp.candidates[0].conflicts[0].type == "unschedulable"
    assert not resp.baseline_old_table.feasible


def test_switch_point_never_straddled():
    # 旧表 q0 常开；帧 999_000 到达、占线 12_000ns，若沿用旧表会跨过 T=1_005_000
    frames = [SimFrame("d1", 0, 0, 999_000, 12_000, False, None)]
    old = build_gcl([({0}, 100_000)])
    new = build_gcl([({0}, 100_000)])
    r = simulate(frames, old, 0, new, 1_005_000)
    assert r.feasible
    assert len(r.schedule) == 1
    s = r.schedule[0]
    assert (s.start_ns, s.end_ns, s.table) == (1_005_000, 1_017_000, "new")

    base = simulate(frames, old, 0)
    assert (base.schedule[0].start_ns, base.schedule[0].end_ns) == (999_000, 1_011_000)


def test_fifo_within_queue_and_strict_priority_across_queues():
    frames = [
        SimFrame("a1", 0, 0, 0, 800, False, None),
        SimFrame("a2", 0, 1, 100, 800, False, None),
        SimFrame("b1", 1, 2, 0, 800, False, None),
    ]
    old = build_gcl([({0, 1}, 90_000), (set(), 10_000)])
    r = simulate(frames, old, 0)
    assert [s.frame_id for s in r.schedule] == ["b1", "a1", "a2"]
    assert [(s.start_ns, s.end_ns) for s in r.schedule] == [(0, 800), (800, 1600), (1600, 2400)]


def test_window_merged_across_cycle_boundary():
    # q5 在周期末尾 3000ns 与下周期开头 2000ns 连续开门 → 合并成 5000ns 窗口
    spec = build_gcl([({5}, 2_000), (set(), 5_000), ({5}, 3_000)])
    assert spec.cycle_ns == 10_000
    # 到达 8_000，需要 4_000ns：只有合并后的窗口 [7_000, 12_000) 容得下
    assert next_fit_start(spec, 0, 5, 8_000, 4_000) == 8_000
    # 5_000ns 的帧则任何窗口都容不下
    assert next_fit_start(spec, 0, 5, 8_000, 5_001) is None


def test_queue_never_open_is_unschedulable():
    frames = [SimFrame("x", 4, 0, 0, 800, False, None)]
    old = build_gcl([({0}, 50_000), (set(), 50_000)])
    r = simulate(frames, old, 0)
    assert not r.feasible
    assert r.conflicts[0].type == "unschedulable"
    assert any(c.type == "not_scheduled" for c in r.conflicts)


def test_tx_time_rounds_up():
    assert tx_time_ns(64, RATE) == 512
    assert tx_time_ns(1500, RATE) == 12_000
    assert tx_time_ns(1, 3) == 2_666_666_667  # 向上取整
