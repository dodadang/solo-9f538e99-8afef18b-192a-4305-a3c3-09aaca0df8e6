"""FastAPI 入口：单出口 802.1Qbv 换表演练。"""

from __future__ import annotations

from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse

from .models import PlanRequest, PlanResponse
from .planner import build_plan

app = FastAPI(
    title="802.1Qbv 单出口换表演练",
    description=(
        "提交新旧门控表、候选生效时刻、链路速率和带到达时刻的帧记录，"
        "仿真单出口发送过程，挑选不耽误控制报文的换表时刻。\n\n"
        "时间单位一律为整数纳秒（ns）。"
    ),
    version="0.1.0",
)


@app.get("/", include_in_schema=False)
def index() -> RedirectResponse:
    return RedirectResponse(url="/docs")


@app.get("/healthz", include_in_schema=False)
def healthz() -> dict:
    return {"status": "ok"}


@app.post("/api/v1/plan", response_model=PlanResponse, summary="评估候选生效时刻并给出换表方案")
def plan(req: PlanRequest) -> PlanResponse:
    try:
        return build_plan(req)
    except ValueError as exc:  # 门控表等构造失败
        raise HTTPException(status_code=422, detail=str(exc)) from exc


# 供 /docs 里直接试用的示例：旧表帮不上忙，必须挑对生效时刻
EXAMPLE_REQUEST: dict = {
    "link_rate_bps": 1_000_000_000,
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


@app.get(
    "/api/v1/example",
    summary="示例请求体",
    description="返回一份可直接粘贴到 POST /api/v1/plan 的示例请求。"
    "其中候选 1030000ns 会让控制帧 c2 错过截止时刻，990000ns 为最早可行切换点。",
)
def example() -> dict:
    return EXAMPLE_REQUEST
