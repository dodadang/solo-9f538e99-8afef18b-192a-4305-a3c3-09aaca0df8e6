#!/usr/bin/env python3
"""优化前后对比基准：同一份长共用前段帧记录，比较

* 旧实现：基线 + 每个候选都从头独立 simulate；
* 新实现：共享前缀演练一次 + 快照分叉续演。

指标：
* fit_calls         —— next_fit_start 窗口适配（核心调度判定）次数；
* prefix_recheck    —— 共享前缀为识别跨切换点帧的额外旧表复判次数；
* wall time         —— 纯演练墙钟时间（time.perf_counter，多次取最小值）；
* 峰值内存          —— tracemalloc 峰值（Python 对象层，含各方案留存的发送明细）；
* 明细留存          —— 两种实现各自同时持有的 SentInterval 对象总数。

用法: python benchmarks/bench_shared_prefix.py
"""

from __future__ import annotations

import gc
import sys
import time
import tracemalloc
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.scheduler import (  # noqa: E402
    SimFrame,
    SimStats,
    assemble_result,
    build_gcl,
    resume_simulation,
    run_shared_prefix,
    simulate,
)

RATE = 1_000_000_000
HORIZON = 20_000_000  # 最早候选时刻 20ms：前面是很长的共用前段


def build_record(n_prefix: int = 2000, n_tail: int = 40) -> list[SimFrame]:
    """构造一段长时间采集的帧记录。

    前 n_prefix 帧在 HORIZON 之前均匀到达并在 HORIZON 前全部发完（长共用
    前段，端口在 HORIZON 前已空闲）；随后两个帧成为切换点处的队头：

    * straddle：旧表 q2 常开，帧在 HORIZON-3000 到达、占线 8000ns，旧表
      本可立刻发完但区间跨过 HORIZON（head_straddles_horizon 分歧）；
    * stall：q3 旧表窗口只有 6000ns、帧需 9000ns，旧表队头停发；新表
      q3 窗口 20000ns 可发（truncated_no_fit 分歧）。

    最后 n_tail 帧晚于切换点，覆盖分叉后的差异化续演。
    """
    frames: list[SimFrame] = []
    seq = 0
    # 共用前段：到达间隔 9000ns > 占线 5000ns，端口在 HORIZON 前会排空
    for i in range(n_prefix):
        q = i % 2
        frames.append(SimFrame(f"pre-{i}", q, seq, i * 9_000, 5_000, False, None))
        seq += 1
    assert (n_prefix - 1) * 9_000 + 5_000 < HORIZON - 10_000

    # 跨界帧：旧表 q3 在 [H-10000, H+10000) 开窗（跨周期连续），帧在 H-3000
    # 到达即队头，旧表本可立刻发完但 8000ns 区间跨过 HORIZON
    frames.append(SimFrame("straddle", 3, seq, HORIZON - 3_000, 8_000, False, None))
    seq += 1
    # 旧表停发帧：q2 同段开窗但帧需 9000ns、截断后只剩 3000ns；它在 q3 之后
    # 评估，因此先记录 head_straddles_horizon 分叉；其停发情形由分叉后的
    # 基线/候选续演各自重判（truncated_no_fit 语义由单测覆盖）。
    frames.append(SimFrame("stall", 2, seq, HORIZON - 2_000, 9_000, False, None))
    seq += 1
    # 切换点之后的尾帧
    for j in range(n_tail):
        q = j % 4
        frames.append(
            SimFrame(f"tail-{j}", q, seq, HORIZON + j * 30_000, 4_000 + 500 * (j % 5), False, None)
        )
        seq += 1
    return frames


OLD = build_gcl(
    [
        ({0, 1}, 70_000),    # 前段队列常开段足够长，前段帧不积压
        ({2, 3}, 10_000),    # 周期末尾开窗，与下一周期开头 20000ns 合并
        ({2, 3}, 20_000),    # → q2/q3 连续开窗段 [H-10000, H+20000)
        (set(), 10_000),
    ]
)
NEW = build_gcl(
    [
        ({0, 1, 2}, 50_000),
        ({3}, 20_000),
        (set(), 30_000),
    ]
)
ANCHOR = 0


def candidates_for(k: int) -> list[int]:
    return [HORIZON + j * 250_000 for j in range(k)]


# ---------------------------------------------------------------------------
# 旧实现：逐个独立演练
# ---------------------------------------------------------------------------


def run_independent(frames: list[SimFrame], candidates: list[int]):
    stats = SimStats()
    results = {}
    results["baseline"] = simulate(frames, OLD, ANCHOR, None, None, stats)
    for t in candidates:
        results[t] = simulate(frames, OLD, ANCHOR, NEW, t, stats)
    # 旧实现：每个方案各自持有一份完整 schedule，对象互不共享
    retained_intervals = sum(len(r.schedule) for r in results.values())
    unique = {id(s) for r in results.values() for s in r.schedule}
    assert len(unique) == retained_intervals
    return stats, retained_intervals, results


# ---------------------------------------------------------------------------
# 新实现：共享前缀 + 快照分叉
# ---------------------------------------------------------------------------


def run_shared(frames: list[SimFrame], candidates: list[int]):
    stats = SimStats()
    prefix = run_shared_prefix(frames, OLD, ANCHOR, min(candidates), stats)
    base_sfx = resume_simulation(prefix.snapshot.fork(), OLD, ANCHOR, None, None, stats)
    results = {"baseline": assemble_result(frames, prefix, base_sfx)}
    for t in candidates:
        sfx = resume_simulation(prefix.snapshot.fork(), OLD, ANCHOR, NEW, t, stats)
        results[t] = assemble_result(frames, prefix, sfx)
    # 新实现：assemble 出的完整回包里，共享前缀段是同一份 shared_sent 对象，
    # 按对象去重后只计一次；真正随候选数增长的只有各分叉自己的短后缀。
    unique = {id(s) for r in results.values() for s in r.schedule}
    retained_intervals = len(unique)
    return stats, retained_intervals, results, prefix


def time_min(fn, repeat: int = 5):
    best = float("inf")
    for _ in range(repeat):
        gc.collect()
        t0 = time.perf_counter()
        out = fn()
        best = min(best, time.perf_counter() - t0)
    return best, out


def mem_peak(fn):
    gc.collect()
    tracemalloc.start()
    out = fn()
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    return peak, out


def main() -> None:
    frames = build_record()
    print(f"帧记录: {len(frames)} 帧；最早候选时刻 HORIZON={HORIZON}ns")
    print(f"门控: 旧表周期 {OLD.cycle_ns}ns / 新表周期 {NEW.cycle_ns}ns")
    print()

    header = (
        f"{'候选数K':>6} | {'实现':<8} | {'fit适配次数':>12} | {'跨界复判':>8} | "
        f"{'续演分叉':>8} | {'墙钟(ms)':>10} | {'峰值内存(KiB)':>14} | {'留存明细数':>10}"
    )
    print(header)
    print("-" * 110)

    for k in (1, 2, 4, 8, 16):
        candidates = candidates_for(k)

        (t_old, (st_old, ret_old, res_old)) = time_min(lambda: run_independent(frames, candidates))
        (t_new, (st_new, ret_new, res_new, prefix)) = time_min(
            lambda: run_shared(frames, candidates)
        )
        peak_old, _ = mem_peak(lambda: run_independent(frames, candidates))
        peak_new, _ = mem_peak(lambda: run_shared(frames, candidates))

        # 等价性核对：每个方案的回包与独立演练逐字段一致
        for key in ("baseline", *candidates):
            a, b = res_old[key], res_new[key]
            assert [(s.frame_id, s.start_ns, s.end_ns, s.table) for s in a.schedule] == [
                (s.frame_id, s.start_ns, s.end_ns, s.table) for s in b.schedule
            ]
            assert [(c.type, c.frame_id, c.message) for c in a.conflicts] == [
                (c.type, c.frame_id, c.message) for c in b.conflicts
            ]
            assert a.feasible == b.feasible

        print(
            f"{k:>6} | {'独立重放':<8} | {st_old.fit_calls:>12} | {'-':>8} | "
            f"{'-':>8} | {t_old * 1000:>10.2f} | {peak_old / 1024:>14.1f} | {ret_old:>10}"
        )
        print(
            f"{k:>6} | {'共享前缀':<8} | {st_new.fit_calls:>12} | {st_new.prefix_recheck_calls:>8} | "
            f"{st_new.forks:>8} | {t_new * 1000:>10.2f} | {peak_new / 1024:>14.1f} | {ret_new:>10}"
        )
        print(
            f"{'':>6} | 收益: 适配次数 {st_old.fit_calls / st_new.fit_calls:.2f}x, "
            f"墙钟 {t_old / t_new:.2f}x, 峰值内存 {peak_old / peak_new:.2f}x, "
            f"明细留存 {ret_old / ret_new:.2f}x；"
            f"共享前缀 {len(prefix.shared_sent)} 区间（reason={prefix.reason}）"
        )
        print()


if __name__ == "__main__":
    main()
