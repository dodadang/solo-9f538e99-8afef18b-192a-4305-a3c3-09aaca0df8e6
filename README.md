# 802.1Qbv 单出口换表演练

产线换交换机门控表（GCL）前的演练工具：网管在 `/docs` 提交新旧 802.1Qbv 门控表、
候选生效时刻、链路速率和一段带到达时刻的帧记录，服务在单出口上仿真发送过程，
挑出一个不耽误控制报文的切换时刻，并列出各帧发送区间；无解时建议沿用旧表并指出冲突。

## 快速开始

```bash
docker compose up --build        # 启动服务
# 浏览器打开 http://localhost:8000/docs （Swagger UI，可直接试 POST /api/v1/plan）

docker compose --profile test run --rm tests   # 在容器内跑自测
```

本地（无 Docker）开发：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --reload    # 服务
pytest -q                        # 自测
python -I benchmarks/bench_shared_prefix.py   # 优化前后调度次数/内存对比
```

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/v1/plan` | 评估候选生效时刻，返回换表方案 |
| GET  | `/api/v1/example` | 返回一份可直接粘贴到 `/docs` 的示例请求 |
| GET  | `/healthz` | 健康检查 |
| GET  | `/docs` | Swagger UI |

**时间一律用整数纳秒（ns）**，队列号 0–7。

请求体（`POST /api/v1/plan`）：

- `link_rate_bps`：链路速率（bit/s）。
- `old_base_time_ns` / `old_gcl`：旧门控表及其循环基准时刻。
- `new_gcl`：新门控表，从生效时刻起循环。
- `candidate_times_ns`：候选生效时刻，逐个仿真评估。
- `frames[]`：帧记录：`queue`、`size_bytes`（可加 `overhead_bytes` 线上开销）、
  `arrival_time_ns`、`kind`（`control` 需填 `deadline_ns`，`normal` 可延后）。

门控表项：`{"open_queues": [..], "duration_ns": ..}`，`open_queues` 为空表示全关（保护带）。

响应要点：

- `recommendation`：`switch`（附 `chosen_effective_time_ns` 与各帧 `schedule`）或
  `keep_old_table`（无解，建议沿用旧表）。
- `candidates[]`：每个候选时刻是否可行及冲突明细。
- `baseline_old_table`：沿用旧表的基线仿真（含各帧发送区间与自身冲突）。

## 实现

- **占线时间**：按线上总字节数 `size_bytes + overhead_bytes` 计算，
  `tx_ns = ceil(bytes*8*1e9 / link_rate_bps)`，整数运算无浮点误差。
- **门控窗口**：GCL 表项顺序循环；同一队列相邻表项合并为连续开窗，跨周期边界仍
  连续的窗口也合并（`app/scheduler.py: _iter_windows`）。旧表窗口在生效时刻处截断，
  生效时刻起由新表决定，因此**切换瞬间出口必然空闲**（不会安排跨切换点的帧）。
- **整帧约束**：一帧必须落在所属队列一段连续开门窗口内发完；窗口剩余放不下时
  等下一段窗口（`next_fit_start`）。
- **发送规则**：单出口同一时刻只发一帧；队列内严格 FIFO（队头阻塞）；多队列同时
  可发时按 802.1Q 严格优先级（队列号大者优先）。
- **判定**：控制帧完成时刻超过 `deadline_ns` 记 `deadline_missed`；门控表下找不到
  能容纳整帧的窗口记 `unschedulable`（含队头阻塞导致的 `not_scheduled`）。
  候选时刻无冲突即可行，取**最早可行**者；全部不可行则建议沿用旧表并列出各候选冲突。
- **仿真**：事件驱动（`_run_engine`），空闲时推进到最近的"下次可发/下一帧到达"事件。

### 多候选共享前缀 + 快照分叉（本次优化）

网管的帧记录通常很长而候选切换时刻集中在后段。优化前 `POST /api/v1/plan` 对基线
和每个候选都**从头独立重放**整段记录，共用的发帧前段被演练 K+1 次，发送明细也按
方案各存一份。优化后（`app/scheduler.py`）：

1. **共享前缀只演练一次**：`run_shared_prefix` 以最早候选时刻 `t_min` 为界，在纯旧表
   （窗口在 `t_min` 处截断）下演练所有方案共用的发帧过程，`shared_sent` 只留存一份，
   不随候选数增长。每个决策点只做一次窗口适配；仅当 `now+tx > t_min`（帧有可能跨过
   切换点）时才额外做一次旧表不截断复判（`prefix_recheck_calls`）。
2. **三类分叉点**，命中即在 `SimSnapshot`（到达游标、各队列 deque、`now`、剩余帧数）
   处停下，之后各方案从同一快照的**独立副本**续演：
   - `head_straddles_horizon`：某队头按未截断旧表此刻就能发完、但区间跨过 `t_min`
     ——基线会发，候选必须在切换点**重判当时的各个队头**；
   - `truncated_no_fit`：截断旧表下某队头切换前找不到能发完的窗口——基线是否因
     队头停发而终止、各候选能否借新表发出，都按各自的新旧表重判；
   - `reach_horizon`：时间推进到切换点，之后各方案门控表不同。
3. **快照分叉续演**：`resume_simulation` 让基线（永不换表）与每个候选（各自的切换
   时刻 + 新表）从同一快照独立续演；`assemble_result` 拼回共享前缀与各自后缀，
   冲突汇总顺序与单次 `simulate` 完全一致，**回包逐字段等价**。`SimFrame` 不可变、
   各分叉只复制队列容器；终态快照（帧已发完）短路返回，不产生续演。
4. 公共 `simulate(...)` 签名保持不变，旧调用方与既有测试无需改动。

等价性保证：`tests/test_shared_prefix.py` 用 600 个固定随机场景（另有 2000 场景
临时压测）逐字段对比共享前缀路径与逐个独立 `simulate` 的基线/候选结果，并端到端
对比 `build_plan_with_stats` 与独立演练拼装的 `PlanResponse`。

## 实测

环境：Python 3.11.2（沙箱无 Docker 守护进程，Compose 仅静态核对，见待补项）。

1. `pytest -q`：**24 passed**。原有 13 个测试（窗口合并、FIFO/严格优先级、截止期
   冲突、无解沿用旧表、API 校验等）全部不变；新增 11 个（`tests/test_shared_prefix.py`）：
   - 切换截断：旧表本可发完的帧跨过候选切换点时，共享前缀以
     `head_straddles_horizon` 分叉，候选在切换点重判队头、帧改由新表发出，区间不跨
     切换点；基线仍按旧表发出跨界区间；
   - 旧表停发：旧表队头找不到能发完的窗口（`truncated_no_fit`）时，基线停发，
     各候选仍按自己的新表独立评估并成功发出；
   - 留存量：200 帧长共用前缀下，共享明细始终只有一份、前缀适配次数不随候选数变化，
     随候选数增长的只有各分叉的短后缀；另含无分叉、空帧、重复候选等边界；
   - 600 个随机场景的共享前缀/独立演练逐字段等价 + 200 个随机 API 端到端等价。
2. `uvicorn app.main:app` 真实 HTTP 实测（curl）：`GET /docs`、`/healthz`、
   `/api/v1/example` 均 200；示例场景结论不变（`chosen=990000`，候选 `1030000`
   不可行、基线不可行）。两个关键场景的实测回包：
   - **切换截断**（q0 常开，1500B 帧 999000ns 到达，候选 1005000/2000000）：
     基线 `[999000,1011000) old`；选中候选 `[1005000,1017000) new`，无帧横跨切换点；
     notes 标注 `head_straddles_horizon` 分叉。
   - **旧表停发**（旧表 q3 窗口 10000ns 容不下 12000ns 帧，新表窗口 20000ns）：
     基线 `unschedulable(big)` + 两帧 `not_scheduled`、schedule 为空；两个候选均
     可行，选中 500000，`big [500000,512000) new`；notes 标注 `truncated_no_fit` 分叉。
3. **优化前后对比**（`python -I benchmarks/bench_shared_prefix.py`，同一份 2042 帧、
   含 2000 帧长共用前段的记录；墙钟取 5 次最小值，内存取 `tracemalloc` 峰值；
   每次运行均校验两实现回包逐字段等价）：

   | 候选数 K | 实现 | fit 适配次数 | 墙钟(ms) | 峰值内存(KiB) | 留存明细数 |
   | --- | --- | --- | --- | --- | --- |
   | 1 | 独立重放 / 共享前缀 | 8592 / 4401 | 24.46 / 13.43 | 988.6 / 684.8 | 4084 / 2084 |
   | 2 | 独立重放 / 共享前缀 | 12882 / 4500 | 34.63 / 12.71 | 1837.4 / 707.5 | 6126 / 2126 |
   | 4 | 独立重放 / 共享前缀 | 21449 / 4685 | 60.31 / 13.47 | 2496.3 / 752.6 | 10210 / 2210 |
   | 8 | 独立重放 / 共享前缀 | 38618 / 5090 | 96.66 / 15.43 | 3994.6 / 847.0 | 18378 / 2378 |
   | 16 | 独立重放 / 共享前缀 | 72978 / 5922 | 196.10 / 20.87 | 8569.1 / 1038.7 | 34714 / 2714 |

   K=16 时：核心调度判定（fit 适配）**12.32x**、墙钟 **9.40x**、峰值内存 **8.25x**、
   同时存活的发送明细对象 **12.79x**（34714 → 2714）。共享前缀的适配次数与明细
   留存量对 K 恒定，新增成本只来自 K+1 个分叉各自的短后缀（本场景每个后缀仅数十帧）。

## 待补项

- 本沙箱没有 Docker 守护进程（无 `docker` CLI、无 `/var/run/docker.sock`），
  `docker compose up --build` 与 `docker compose --profile test run tests` 未实际
  跑过；Dockerfile/compose/.dockerignore 仅做静态核对（COPY 路径、test profile、
  healthcheck、构建上下文）。请在有 Docker 的机器上验证首启与 `/docs` 试跑。
- 调度是确定性仿真（严格优先级 + FIFO），不是最优求解：存在"换个发送顺序就能赶上
  截止期"但被判不可行的情形；如需可叠加截止期感知（EDF）选帧或可行性证明。
- 假设：单一出口、存储转发、无抢占（frame preemption）、无帧间间隙之外的链路开销
  （可用 `overhead_bytes` 补）、候选时刻粒度为 ns。
- 未做鉴权/限流/持久化，演练结果不落库；如需审计可加请求日志与结果存档。
- 未建模切换本身的硬件耗时（GCL 重载时间），如需可在生效时刻前加保护带参数。
- 基准脚本的内存数字为 `tracemalloc` 的 Python 对象层峰值，不含解释器基线与 C 扩展；
  跨机器/版本的绝对值会有差异，应看同机对比的倍率。
