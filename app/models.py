"""API 请求/响应模型。时间单位一律为整数纳秒（ns）。"""

from __future__ import annotations

from typing import Literal, Optional

from pydantic import BaseModel, Field, field_validator, model_validator


class GclEntryIn(BaseModel):
    """802.1Qbv 门控表项：本时段内开门的队列 + 时段长度。"""

    open_queues: list[int] = Field(
        default_factory=list,
        description="本时段内开门的队列号（0-7）；空列表表示全部关闭（保护带）",
    )
    duration_ns: int = Field(gt=0, description="本表项持续时间（ns）")

    @field_validator("open_queues")
    @classmethod
    def _check_queues(cls, v: list[int]) -> list[int]:
        for q in v:
            if not 0 <= q <= 7:
                raise ValueError(f"队列号 {q} 越界（应为 0-7）")
        if len(set(v)) != len(v):
            raise ValueError("同一表项内队列号重复")
        return v


class FrameIn(BaseModel):
    id: str = Field(min_length=1, description="帧标识，需唯一")
    queue: int = Field(ge=0, le=7, description="所属队列（0-7），队列号大者优先级高")
    size_bytes: int = Field(gt=0, description="帧长（字节）")
    overhead_bytes: int = Field(
        default=0, ge=0, description="线上额外开销字节（如前导码/帧间隙），计入占线时间"
    )
    arrival_time_ns: int = Field(ge=0, description="到达出口队列的时刻（ns）")
    kind: Literal["control", "normal"] = Field(
        default="normal", description="control=控制帧（有截止时刻）；normal=普通帧（可延后）"
    )
    deadline_ns: Optional[int] = Field(
        default=None, ge=0, description="控制帧必须在此之前发完（ns）；控制帧必填"
    )

    @model_validator(mode="after")
    def _control_needs_deadline(self) -> "FrameIn":
        if self.kind == "control" and self.deadline_ns is None:
            raise ValueError(f"控制帧 {self.id} 必须填写 deadline_ns")
        return self


class PlanRequest(BaseModel):
    link_rate_bps: int = Field(gt=0, description="链路速率（bit/s），如 1000000000 表示 1G")
    old_base_time_ns: int = Field(ge=0, description="旧门控表循环基准时刻（ns）")
    old_gcl: list[GclEntryIn] = Field(min_length=1, description="旧 802.1Qbv 门控表，按基准时刻循环")
    new_gcl: list[GclEntryIn] = Field(min_length=1, description="新 802.1Qbv 门控表，从生效时刻起循环")
    candidate_times_ns: list[int] = Field(
        min_length=1, description="候选生效时刻（ns），将从中选出可用的切换时刻"
    )
    frames: list[FrameIn] = Field(default_factory=list, description="带到达时刻的帧记录")

    @field_validator("candidate_times_ns")
    @classmethod
    def _check_candidates(cls, v: list[int]) -> list[int]:
        for t in v:
            if t < 0:
                raise ValueError("候选生效时刻不能为负")
        return v

    @field_validator("frames")
    @classmethod
    def _check_frame_ids(cls, v: list[FrameIn]) -> list[FrameIn]:
        ids = [f.id for f in v]
        if len(set(ids)) != len(ids):
            raise ValueError("帧 id 重复")
        return v


class SentIntervalOut(BaseModel):
    frame_id: str
    queue: int
    start_ns: int = Field(description="发送开始时刻（ns）")
    end_ns: int = Field(description="发送完成时刻（ns）")
    table: Literal["old", "new"] = Field(description="发送时生效的门控表")


class ConflictOut(BaseModel):
    type: Literal["unschedulable", "not_scheduled", "deadline_missed"]
    frame_id: Optional[str]
    message: str


class CandidateOut(BaseModel):
    time_ns: int
    feasible: bool
    conflicts: list[ConflictOut]
    port_busy_ns: int = Field(description="该候选下出口总占线时间（ns）")
    last_tx_end_ns: Optional[int] = Field(description="该候选下最后一帧完成时刻（ns）")


class BaselineOut(BaseModel):
    """沿用旧表（不换表）的基线结果。"""

    feasible: bool
    conflicts: list[ConflictOut]
    schedule: list[SentIntervalOut]
    port_busy_ns: int
    last_tx_end_ns: Optional[int]


class PlanResponse(BaseModel):
    recommendation: Literal["switch", "keep_old_table"] = Field(
        description="switch=按选出的生效时刻换表；keep_old_table=无解，建议沿用旧表"
    )
    chosen_effective_time_ns: Optional[int] = Field(
        description="选中的生效时刻（ns）；无解时为 null"
    )
    schedule: list[SentIntervalOut] = Field(description="选中生效时刻下各帧的发送区间")
    candidates: list[CandidateOut] = Field(description="各候选生效时刻的评估结果")
    baseline_old_table: BaselineOut = Field(description="沿用旧表的基线仿真结果")
    notes: list[str] = Field(default_factory=list)
