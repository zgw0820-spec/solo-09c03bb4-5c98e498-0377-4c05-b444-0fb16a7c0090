"""Pydantic request/response models for the OOM diagnosis API.

All monotonic timestamps are **seconds since the start of the node boot**
identified by ``boot_id``.  Container run intervals are half-open:
``[start_monotonic, end_monotonic)``.

memory.pressure samples use **monotonic microseconds since boot** instead:
``sampled_monotonic_us`` is when the PSI file was read and ``full_total_us``
is the cumulative ``full`` stall total reported by cgroup v2 at that instant.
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


# ------------------------------------------------------- memory.pressure (PSI)
class PressureSampleInput(BaseModel):
    """One reading of a cgroup v2 ``memory.pressure`` ``full`` total.

    Samples may be ingested before the run interval they belong to is known;
    only ``boot_id`` + cgroup path + monotonic timestamps are required up front.
    """

    model_config = ConfigDict(extra="forbid")

    boot_id: BootId
    cgroup_path: str = Field(
        description="cgroup the memory.pressure file was read from."
    )
    sampled_monotonic_us: int = Field(
        ge=0,
        description=(
            "Monotonic-clock microseconds since node boot when the sample was "
            "taken (CLOCK_MONOTONIC at read time)."
        ),
    )
    full_total_us: int = Field(
        ge=0,
        description=(
            "Cumulative 'full' stall total in microseconds reported by "
            "memory.pressure at sampling time; monotonically non-decreasing "
            "while the cgroup exists."
        ),
    )

    @field_validator("cgroup_path")
    @classmethod
    def _normalize_path(cls, value: str) -> str:
        return normalize_cgroup_path(value)


class PressureSampleBatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    samples: list[PressureSampleInput] = Field(min_length=1, max_length=10000)


class PressureSampleBatchResponse(BaseModel):
    batch_id: str
    received: int
    inserted: int
    duplicates: int
    inserted_ids: list[int]
    duplicated_keys: list[str] = Field(
        description=(
            "Keys of samples already present, formatted "
            "'<cgroup_path>@<sampled_monotonic_us>'."
        )
    )


class PressureSampleView(BaseModel):
    id: int
    batch_id: str
    boot_id: str
    cgroup_path: str
    sampled_monotonic_us: int
    full_total_us: int


class PressureSampleListResponse(BaseModel):
    boot_id: str
    count: int
    samples: list[PressureSampleView]


class PressureAssessmentRequest(BaseModel):
    """Windowed PSI stall assessment against one committed run interval."""

    model_config = ConfigDict(extra="forbid")

    boot_id: BootId
    interval_id: int = Field(gt=0)
    from_monotonic_us: int = Field(
        ge=0, description="Window start in monotonic microseconds; included."
    )
    to_monotonic_us: int = Field(
        ge=0, description="Window end in monotonic microseconds; excluded."
    )
    threshold_ratio: float = Field(
        gt=0.0,
        le=1.0,
        description=(
            "Stall-time / elapsed-time ratio that counts as 'reached'; "
            "compared against the bounded ratios with inclusive comparisons."
        ),
    )

    @model_validator(mode="after")
    def _check_window(self) -> "PressureAssessmentRequest":
        if self.to_monotonic_us <= self.from_monotonic_us:
            raise ValueError("to_monotonic_us must be greater than from_monotonic_us")
        return self


class PressureUnknownSegment(BaseModel):
    """A piece of the window whose stall contribution cannot be bounded."""

    from_monotonic_us: int
    to_monotonic_us: int
    reason: Literal["uncovered", "counter_regressed", "increment_exceeds_elapsed"]


class PressureAssessmentResponse(BaseModel):
    boot_id: str
    interval_id: int
    cgroup_path: str
    from_monotonic_us: int
    to_monotonic_us: int
    window_elapsed_us: int
    threshold_ratio: float
    verdict: Literal["reached", "below", "insufficient_evidence"]
    stall_min_us: int = Field(
        description=(
            "Minimum full-stall microseconds provably inside the window, "
            "using only increments fully constrained by adjacent readings."
        )
    )
    stall_max_us: int = Field(
        description=(
            "Maximum full-stall microseconds compatible with every reading, "
            "including stalls that may have happened in uncovered parts."
        )
    )
    ratio_lower_bound: float
    ratio_upper_bound: float
    unknown_elapsed_us: int = Field(
        description="Total window microseconds classified as unknown."
    )
    unknown_segments: list[PressureUnknownSegment]
    samples_used: int = Field(
        description=(
            "Committed samples from this boot and cgroup participating in the "
            "evaluation (readings bracketing or inside the window)."
        )
    )
    evidence_batch_high_watermark: str = Field(
        description=(
            "batch_id of the newest committed evidence visible to this "
            "evaluation; identical across one assessment's snapshot."
        )
    )
