"""OOM kill attribution API.

Run locally:  uvicorn app.main:app --reload
Container:    docker compose up --build
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from .db import ConflictError, Database
from .models import (
    DiagnosisResponse,
    IntervalBatchRequest,
    IntervalBatchResponse,
    IntervalListResponse,
    OomKillBatchRequest,
    OomKillBatchResponse,
    OomKillEntry,
    PressureAssessmentRequest,
    PressureAssessmentResponse,
    PressureSampleBatchRequest,
    PressureSampleBatchResponse,
    PressureSampleListResponse,
)


def create_app(database_path: str | None = None) -> FastAPI:
    db_path = database_path or os.environ.get("OOM_DB_PATH", "./data/oom.sqlite3")
    database = Database(db_path)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        yield

    app = FastAPI(
        title="Node OOM Kill Diagnoser",
        version="1.0.0",
        description=(
            "Attributions of container process OOM kills to container run "
            "intervals on one node boot. Monotonic timestamps are seconds since "
            "boot; run intervals are half-open [start, end)."
        ),
        lifespan=lifespan,
    )
    app.state.database = database

    def get_db() -> Database:
        return app.state.database

    @app.exception_handler(ConflictError)
    async def _conflict_handler(request: Request, exc: ConflictError) -> JSONResponse:
        return JSONResponse(
            status_code=409,
            content={
                "detail": "interval batch rejected: overlapping intervals",
                "batch_id": exc.batch_id,
                "applied": False,
                "conflicts": exc.conflicts,
            },
        )

    @app.get("/healthz", tags=["ops"])
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    # ------------------------------------------------------------------ ingest
    @app.post(
        "/api/v1/oom-kills",
        response_model=OomKillBatchResponse,
        status_code=201,
        tags=["ingest"],
        summary="Ingest one journal excerpt of OOM kills (deduplicated by cursor)",
    )
    def ingest_oom_kills(
        payload: OomKillBatchRequest, db: Database = Depends(get_db)
    ) -> OomKillBatchResponse:
        return OomKillBatchResponse(**db.ingest_oom_kills(payload.entries))

    @app.post(
        "/api/v1/intervals",
        response_model=IntervalBatchResponse,
        status_code=201,
        tags=["ingest"],
        summary="Ingest exited-container run intervals; conflicting batch is rejected",
        responses={
            409: {
                "description": (
                    "The whole batch was rejected because two intervals on the "
                    "same boot and cgroup path overlap; nothing was written."
                )
            }
        },
    )
    def ingest_intervals(
        payload: IntervalBatchRequest, db: Database = Depends(get_db)
    ) -> IntervalBatchResponse:
        return IntervalBatchResponse(**db.ingest_intervals(payload.intervals))

    @app.post(
        "/api/v1/memory-pressure/samples",
        response_model=PressureSampleBatchResponse,
        status_code=201,
        tags=["ingest"],
        summary=(
            "Backfill cgroup v2 memory.pressure 'full' samples; allowed before "
            "the run interval is known (deduplicated per reading instant)"
        ),
    )
    def ingest_pressure_samples(
        payload: PressureSampleBatchRequest,
        db: Database = Depends(get_db),
    ) -> PressureSampleBatchResponse:
        return PressureSampleBatchResponse(
            **db.ingest_pressure_samples(payload.samples)
        )

    # ----------------------------------------------------------------- queries
    @app.get(
        "/api/v1/boots/{boot_id}/intervals",
        response_model=IntervalListResponse,
        tags=["query"],
        summary="List committed run intervals for a boot (used for path reuse checks)",
    )
    def list_intervals(boot_id: str, db: Database = Depends(get_db)) -> IntervalListResponse:
        intervals = db.list_intervals(boot_id)
        return IntervalListResponse(boot_id=boot_id, count=len(intervals), intervals=intervals)

    @app.get(
        "/api/v1/boots/{boot_id}/diagnoses",
        response_model=DiagnosisResponse,
        tags=["query"],
        summary="Diagnose kills in [from, to) for one boot; pending until backfilled",
    )
    def diagnoses(
        boot_id: str,
        from_monotonic: float = Query(0, ge=0, alias="from"),
        to_monotonic: float = Query(..., ge=0, alias="to"),
        status: str | None = Query(
            None,
            pattern="^(attributed|pending_verification)$",
            description="Optional filter; summary always reflects the whole window.",
        ),
        db: Database = Depends(get_db),
    ) -> DiagnosisResponse:
        if to_monotonic <= from_monotonic:
            raise HTTPException(
                status_code=422, detail="'to' must be greater than 'from'"
            )
        summary, items = db.diagnose(boot_id, from_monotonic, to_monotonic, status)
        return DiagnosisResponse(
            boot_id=boot_id,
            from_monotonic=from_monotonic,
            to_monotonic=to_monotonic,
            summary=summary,
            diagnoses=items,
        )

    @app.get(
        "/api/v1/boots/{boot_id}/oom-kills",
        tags=["query"],
        summary="Raw ingested kill records for a boot (audit)",
    )
    def oom_kills(boot_id: str, db: Database = Depends(get_db)) -> dict:
        rows = db.list_oom_kills(boot_id)
        return {"boot_id": boot_id, "count": len(rows), "oom_kills": rows}

    @app.get(
        "/api/v1/boots/{boot_id}/memory-pressure/samples",
        response_model=PressureSampleListResponse,
        tags=["query"],
        summary="List committed memory.pressure samples for a boot (audit)",
    )
    def list_pressure_samples(
        boot_id: str, db: Database = Depends(get_db)
    ) -> PressureSampleListResponse:
        rows = db.list_pressure_samples(boot_id)
        return PressureSampleListResponse(
            boot_id=boot_id,
            count=len(rows),
            samples=rows,
        )

    @app.post(
        "/api/v1/memory-pressure/assessments",
        response_model=PressureAssessmentResponse,
        tags=["query"],
        summary=(
            "Bound the full-stall ratio of one run interval over a window; "
            "uses a single committed-data snapshot per evaluation"
        ),
        responses={
            404: {
                "description": (
                    "The interval_id does not exist or belongs to another boot."
                )
            },
            422: {
                "description": (
                    "The assessment window is not fully inside the run "
                    "interval, or the request failed field validation."
                )
            },
        },
    )
    def assess_pressure(
        payload: PressureAssessmentRequest,
        db: Database = Depends(get_db),
    ) -> PressureAssessmentResponse:
        try:
            result = db.assess_pressure(
                boot_id=payload.boot_id,
                interval_id=payload.interval_id,
                from_us=payload.from_monotonic_us,
                to_us=payload.to_monotonic_us,
                threshold_ratio=payload.threshold_ratio,
            )
        except LookupError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return PressureAssessmentResponse(**result)

    return app


app = create_app()
