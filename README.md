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
- **仿真**：事件驱动（`simulate`），空闲时推进到最近的"下次可发/下一帧到达"事件。

## 实测

本仓库交付前在 Python 3.11 环境实测（本沙箱无 Docker，Compose 启动未实测，见待补项）：

1. `pytest -q`：**13 passed**（`tests/`：窗口合并、跨切换点不跨帧、FIFO/严格优先级、
   截止期冲突、无解沿用旧表、API 校验等；发送区间用独立的门控状态函数交叉校验）。
2. `uvicorn app.main:app` 启动后 curl 实测：
   - `GET /docs`、`/healthz`、`/api/v1/example` 均 200。
   - 示例场景（控制帧 c2 到达 1_025_000ns、截止 1_080_000ns，旧表帮不上忙）：
     返回 `recommendation=switch`、`chosen_effective_time_ns=990000`，
     c2 发送区间 `[1050000, 1050512]`（新表）；候选 `1030000` 不可行
     （c2 晚 10512ns）；基线沿用旧表 c2 晚 20512ns。
   - 新表不开 q7 门的场景：返回 `recommendation=keep_old_table`，两个候选均报
     `unschedulable`（c2 找不到连续开门窗口），基线可行，notes 建议沿用旧表。

## 待补项

- 本沙箱没有 Docker，`docker compose up` 未实际跑过；Dockerfile/compose 仅静态核对，
  请在有 Docker 的机器上验证首启。
- 调度是确定性仿真（严格优先级 + FIFO），不是最优求解：存在"换个发送顺序就能赶上
  截止期"但被判不可行的情形；如需可叠加截止期感知（EDF）选帧或可行性证明。
- 假设：单一出口、存储转发、无抢占（frame preemption）、无帧间间隙之外的链路开销
  （可用 `overhead_bytes` 补）、候选时刻粒度为 ns。
- 未做鉴权/限流/持久化，演练结果不落库；如需审计可加请求日志与结果存档。
- 未建模切换本身的硬件耗时（GCL 重载时间），如需可在生效时刻前加保护带参数。
