"""API 层测试：/docs 可用、/api/v1/plan 行为与参数校验。"""

from __future__ import annotations

import copy

from fastapi.testclient import TestClient

from app.main import EXAMPLE_REQUEST, app

client = TestClient(app)


def test_docs_and_healthz_available():
    assert client.get("/healthz").json() == {"status": "ok"}
    r = client.get("/docs")
    assert r.status_code == 200
    r = client.get("/", follow_redirects=False)
    assert r.status_code == 307 and r.headers["location"] == "/docs"


def test_example_endpoint_payload_is_plannable():
    payload = client.get("/api/v1/example").json()
    r = client.post("/api/v1/plan", json=payload)
    assert r.status_code == 200
    body = r.json()
    assert body["recommendation"] == "switch"
    assert body["chosen_effective_time_ns"] == 990_000
    assert len(body["schedule"]) == 4
    by_t = {c["time_ns"]: c for c in body["candidates"]}
    assert by_t[990_000]["feasible"] and by_t[1_000_000]["feasible"]
    assert not by_t[1_030_000]["feasible"]
    assert by_t[1_030_000]["conflicts"][0]["type"] == "deadline_missed"
    assert not body["baseline_old_table"]["feasible"]


def test_plan_switch_response_shape():
    r = client.post("/api/v1/plan", json=EXAMPLE_REQUEST)
    assert r.status_code == 200
    body = r.json()
    for s in body["schedule"]:
        assert set(s) == {"frame_id", "queue", "start_ns", "end_ns", "table"}
        assert s["end_ns"] > s["start_ns"]
    # 切换点无帧横跨
    t = body["chosen_effective_time_ns"]
    assert all(not (s["start_ns"] < t < s["end_ns"]) for s in body["schedule"])


def test_plan_keep_old_table_when_no_candidate_works():
    payload = copy.deepcopy(EXAMPLE_REQUEST)
    payload["new_gcl"] = [
        {"open_queues": [0, 1], "duration_ns": 90_000},
        {"open_queues": [], "duration_ns": 10_000},
    ]
    payload["frames"][3]["deadline_ns"] = 2_000_000  # 旧表下可行
    r = client.post("/api/v1/plan", json=payload)
    assert r.status_code == 200
    body = r.json()
    assert body["recommendation"] == "keep_old_table"
    assert body["chosen_effective_time_ns"] is None
    assert body["schedule"] == []
    assert all(not c["feasible"] for c in body["candidates"])
    assert body["baseline_old_table"]["feasible"]
    assert any("沿用旧表" in n for n in body["notes"])


def test_validation_errors():
    # 控制帧缺截止时刻
    bad = copy.deepcopy(EXAMPLE_REQUEST)
    bad["frames"][0] = {"id": "cX", "queue": 7, "size_bytes": 64,
                        "arrival_time_ns": 0, "kind": "control"}
    assert client.post("/api/v1/plan", json=bad).status_code == 422

    # 帧 id 重复
    bad = copy.deepcopy(EXAMPLE_REQUEST)
    bad["frames"][1]["id"] = "c1"
    assert client.post("/api/v1/plan", json=bad).status_code == 422

    # 候选时刻为空
    bad = copy.deepcopy(EXAMPLE_REQUEST)
    bad["candidate_times_ns"] = []
    assert client.post("/api/v1/plan", json=bad).status_code == 422

    # 队列号越界
    bad = copy.deepcopy(EXAMPLE_REQUEST)
    bad["frames"][0]["queue"] = 8
    assert client.post("/api/v1/plan", json=bad).status_code == 422

    # 门控表为空
    bad = copy.deepcopy(EXAMPLE_REQUEST)
    bad["old_gcl"] = []
    assert client.post("/api/v1/plan", json=bad).status_code == 422
