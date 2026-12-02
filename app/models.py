"""Pydantic request/response models for the OOM diagnosis API.

All monotonic timestamps are **seconds since the start of the node boot**
identified by ``boot_id``.  Container run intervals are half-open:
``[start_monotonic, end_monotonic)``.
"""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator, model_validator

from .cgroups import classify_oom_memcg, normalize_cgroup_path

BootId = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True,
        min_length=1,
        max_length=128,
        pattern=r"^[A-Za-z0-9._:-]+$",
    ),
]
ContainerId = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True,
        min_length=1,
        max_length=128,
        pattern=r"^[A-Za-z0-9._:-]+$",
    ),
]
JournalCursor = Annotated[
    str,
    StringConstraints(strip_whitespace=True, min_length=1, max_length=512),
]


class OomKillEntry(BaseModel):
    """One OOM-kill record taken from the node journal."""

    model_config = ConfigDict(extra="forbid")

    boot_id: BootId
    journal_cursor: JournalCursor = Field(
        description="Opaque journal cursor; used to deduplicate re-read excerpts."
    )
    event_monotonic: float = Field(
        ge=0,
        description="Monotonic seconds since node boot when the kill was logged.",
    )
    task_memcg: str = Field(
        description="cgroup of the killed task (``task_memcg`` in the kernel excerpt)."
    )
    oom_memcg: str | None = Field(
        default=None,
        description=(
            "cgroup whose limit triggered the OOM (``oom_memcg``); null/empty/root "
            "means a global node-level OOM."
        ),
    )
    pid: int | None = Field(default=None, ge=0)
    process_name: str | None = Field(default=None, max_length=256)
    message: str | None = Field(
        default=None,
        max_length=8192,
        description="Optional raw kernel excerpt line kept for audit.",
    )

    @field_validator("task_memcg")
    @classmethod
    def _normalize_task_memcg(cls, value: str) -> str:
        return normalize_cgroup_path(value)

    @field_validator("oom_memcg")
    @classmethod
    def _validate_oom_memcg(cls, value: str | None) -> str | None:
        if value is None:
            return None
        # Validates path syntax; global markers are accepted as-is.
        classify_oom_memcg(value)
        return value.strip()


class OomKillBatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    entries: list[OomKillEntry] = Field(min_length=1, max_length=5000)


class OomKillBatchResponse(BaseModel):
    batch_id: str
    received: int
    inserted: int
    duplicates: int
    inserted_ids: list[int]
    duplicated_cursors: list[str]


class ContainerIntervalInput(BaseModel):
    """A completed container run interval on one node boot."""

    model_config = ConfigDict(extra="forbid")

    boot_id: BootId
    container_id: ContainerId
    cgroup_path: str = Field(description="cgroup path the container ran in.")
    start_monotonic: float = Field(
        ge=0, description="Monotonic seconds since boot; the start is included."
    )
    end_monotonic: float = Field(
        ge=0, description="Monotonic seconds since boot; the end is excluded."
    )

    @field_validator("cgroup_path")
    @classmethod
    def _normalize_path(cls, value: str) -> str:
        return normalize_cgroup_path(value)

    @model_validator(mode="after")
    def _check_interval(self) -> "ContainerIntervalInput":
        if self.end_monotonic <= self.start_monotonic:
            raise ValueError("end_monotonic must be greater than start_monotonic")
        return self


class IntervalBatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    intervals: list[ContainerIntervalInput] = Field(min_length=1, max_length=5000)


class IntervalBatchResponse(BaseModel):
    batch_id: str
    received: int
    created: int
    duplicates: int
    created_ids: list[int]


class IntervalView(BaseModel):
    id: int
    batch_id: str
    boot_id: str
    container_id: str
    cgroup_path: str
    start_monotonic: float
    end_monotonic: float


class IntervalListResponse(BaseModel):
    boot_id: str
    count: int
    intervals: list[IntervalView]


class ContainerAttribution(BaseModel):
    container_id: str
    cgroup_path: str
    start_monotonic: float
    end_monotonic: float
    interval_id: int


class Diagnosis(BaseModel):
    journal_cursor: str
    event_monotonic: float
    task_memcg: str
    oom_memcg: str | None
    is_global_oom: bool
    triggering_level: str = Field(
        description="Offending memcg path, or the literal 'node' for a global OOM."
    )
    attribution_status: Literal["attributed", "pending_verification"]
    attribution_reason: str | None = Field(
        default=None,
        description=(
            "For pending_verification: 'no_containing_interval' when no run "
            "interval covers the task cgroup/time."
        ),
    )
    container: ContainerAttribution | None
    pid: int | None
    process_name: str | None


class DiagnosisSummary(BaseModel):
    total: int
    attributed: int
    pending_verification: int
    global_oom: int


class DiagnosisResponse(BaseModel):
    boot_id: str
    from_monotonic: float
    to_monotonic: float
    window_inclusive_start: bool = True
    window_inclusive_end: bool = False
    summary: DiagnosisSummary
    diagnoses: list[Diagnosis]
