"""SQLite persistence and query logic for OOM diagnosis.

Design notes
------------
* Every write happens in a single ``BEGIN IMMEDIATE`` transaction, so a
  rejected interval batch leaves previously committed data untouched and
  readers keep seeing committed results (WAL mode).
* Diagnoses are computed at read time from immutable OOM-kill rows plus the
  interval rows currently committed.  A late interval backfill therefore
  changes future query results from ``pending_verification`` to ``attributed``
  without rewriting historical facts.
* Container intervals are half-open: ``[start_monotonic, end_monotonic)``.
* ``(boot_id, journal_cursor)`` is unique: re-reading a journal excerpt is
  idempotent.
"""

from __future__ import annotations

import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from .cgroups import classify_oom_memcg
from .models import (
    ContainerIntervalInput,
    Diagnosis,
    DiagnosisSummary,
    IntervalView,
    OomKillEntry,
)

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS batches (
    batch_id      TEXT PRIMARY KEY,
    kind          TEXT NOT NULL CHECK (kind IN ('oom_kills', 'intervals')),
    received      INTEGER NOT NULL,
    applied       INTEGER NOT NULL,
    created_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS oom_kills (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id          TEXT NOT NULL REFERENCES batches(batch_id),
    boot_id           TEXT NOT NULL,
    journal_cursor    TEXT NOT NULL,
    event_monotonic   REAL NOT NULL,
    task_memcg        TEXT NOT NULL,
    oom_memcg         TEXT,
    is_global_oom     INTEGER NOT NULL,
    triggering_level  TEXT NOT NULL,
    pid               INTEGER,
    process_name      TEXT,
    message           TEXT,
    received_at       TEXT NOT NULL,
    UNIQUE (boot_id, journal_cursor)
);

CREATE INDEX IF NOT EXISTS idx_oom_window
    ON oom_kills (boot_id, event_monotonic);

CREATE TABLE IF NOT EXISTS container_intervals (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id         TEXT NOT NULL REFERENCES batches(batch_id),
    boot_id          TEXT NOT NULL,
    container_id     TEXT NOT NULL,
    cgroup_path      TEXT NOT NULL,
    start_monotonic  REAL NOT NULL,
    end_monotonic    REAL NOT NULL,
    received_at      TEXT NOT NULL,
    UNIQUE (boot_id, container_id, cgroup_path, start_monotonic, end_monotonic),
    CHECK (end_monotonic > start_monotonic)
);

CREATE INDEX IF NOT EXISTS idx_interval_lookup
    ON container_intervals (boot_id, cgroup_path, start_monotonic);
"""


class ConflictError(Exception):
    """Raised when an interval batch contains overlapping runs."""

    def __init__(self, batch_id: str, conflicts: list[dict[str, Any]]) -> None:
        super().__init__("interval batch rejected: overlapping intervals")
        self.batch_id = batch_id
        self.conflicts = conflicts


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _new_batch_id() -> str:
    return uuid.uuid4().hex


class Database:
    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        parent = Path(self.path).parent
        parent.mkdir(parents=True, exist_ok=True)
        self._init_lock = threading.Lock()
        with self._init_lock:
            self._init_schema()

    # ------------------------------------------------------------------ setup
    def _init_schema(self) -> None:
        conn = sqlite3.connect(self.path, timeout=30.0)
        try:
            conn.executescript(SCHEMA)
        finally:
            conn.close()

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.path, timeout=30.0, isolation_level=None, check_same_thread=False
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=30000")
        return conn

    # ------------------------------------------------------------- ingest OOM
    def ingest_oom_kills(
        self, entries: Iterable[OomKillEntry]
    ) -> dict[str, Any]:
        entries = list(entries)
        batch_id = _new_batch_id()
        now = _utcnow()
        inserted_ids: list[int] = []
        duplicates: list[str] = []

        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "INSERT INTO batches (batch_id, kind, received, applied, created_at) "
                "VALUES (?, 'oom_kills', ?, 0, ?)",
                (batch_id, len(entries), now),
            )
            inserted = 0
            for entry in entries:
                is_global, level = classify_oom_memcg(entry.oom_memcg)
                try:
                    cur = conn.execute(
                        """
                        INSERT INTO oom_kills (
                            batch_id, boot_id, journal_cursor, event_monotonic,
                            task_memcg, oom_memcg, is_global_oom, triggering_level,
                            pid, process_name, message, received_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            batch_id,
                            entry.boot_id,
                            entry.journal_cursor,
                            entry.event_monotonic,
                            entry.task_memcg,
                            entry.oom_memcg,
                            int(is_global),
                            level,
                            entry.pid,
                            entry.process_name,
                            entry.message,
                            now,
                        ),
                    )
                except sqlite3.IntegrityError:
                    duplicates.append(entry.journal_cursor)
                    continue
                inserted += 1
                inserted_ids.append(int(cur.lastrowid))
            conn.execute(
                "UPDATE batches SET applied = ? WHERE batch_id = ?",
                (inserted, batch_id),
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

        return {
            "batch_id": batch_id,
            "received": len(entries),
            "inserted": inserted,
            "duplicates": len(duplicates),
            "inserted_ids": inserted_ids,
            "duplicated_cursors": duplicates,
        }

    # -------------------------------------------------------- ingest intervals
    def ingest_intervals(
        self, intervals: Iterable[ContainerIntervalInput]
    ) -> dict[str, Any]:
        intervals = list(intervals)
        batch_id = _new_batch_id()

        # Exact re-submissions are idempotent, not conflicts; dedupe first so
        # they do not shadow real overlaps.
        unique: list[ContainerIntervalInput] = []
        seen: set[tuple[Any, ...]] = set()
        duplicates = 0
        for item in intervals:
            key = (
                item.boot_id,
                item.container_id,
                item.cgroup_path,
                item.start_monotonic,
                item.end_monotonic,
            )
            if key in seen:
                duplicates += 1
                continue
            seen.add(key)
            unique.append(item)

        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conflicts = self._find_conflicts(conn, unique)
            if conflicts:
                raise ConflictError(batch_id, conflicts)

            now = _utcnow()
            conn.execute(
                "INSERT INTO batches (batch_id, kind, received, applied, created_at) "
                "VALUES (?, 'intervals', ?, 0, ?)",
                (batch_id, len(intervals), now),
            )
            created_ids: list[int] = []
            skipped_existing = 0
            for item in unique:
                try:
                    cur = conn.execute(
                        """
                        INSERT INTO container_intervals (
                            batch_id, boot_id, container_id, cgroup_path,
                            start_monotonic, end_monotonic, received_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            batch_id,
                            item.boot_id,
                            item.container_id,
                            item.cgroup_path,
                            item.start_monotonic,
                            item.end_monotonic,
                            now,
                        ),
                    )
                except sqlite3.IntegrityError:
                    skipped_existing += 1
                    continue
                created_ids.append(int(cur.lastrowid))
            applied = len(created_ids)
            conn.execute(
                "UPDATE batches SET applied = ? WHERE batch_id = ?",
                (applied, batch_id),
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

        return {
            "batch_id": batch_id,
            "received": len(intervals),
            "created": len(created_ids),
            "duplicates": duplicates + skipped_existing,
            "created_ids": created_ids,
        }

    @staticmethod
    def _find_conflicts(
        conn: sqlite3.Connection, items: list[ContainerIntervalInput]
    ) -> list[dict[str, Any]]:
        """Return conflicts for overlaps among the batch or with stored rows.

        Two half-open intervals overlap when ``a.start < b.end`` and
        ``b.start < a.end``.  Only records from the same node boot and the
        same canonical cgroup path are compared.
        """

        conflicts: list[dict[str, Any]] = []
        by_key: dict[tuple[str, str], list[ContainerIntervalInput]] = {}
        for item in items:
            by_key.setdefault((item.boot_id, item.cgroup_path), []).append(item)

        for (boot_id, cgroup_path), group in by_key.items():
            group_sorted = sorted(group, key=lambda i: (i.start_monotonic, i.end_monotonic))
            min_start = group_sorted[0].start_monotonic
            max_end = max(i.end_monotonic for i in group_sorted)

            stored = conn.execute(
                """
                SELECT id, container_id, start_monotonic, end_monotonic
                FROM container_intervals
                WHERE boot_id = ? AND cgroup_path = ?
                  AND start_monotonic < ? AND end_monotonic > ?
                ORDER BY start_monotonic, id
                """,
                (boot_id, cgroup_path, max_end, min_start),
            ).fetchall()

            for item in group_sorted:
                for row in stored:
                    exact_duplicate = (
                        row["container_id"] == item.container_id
                        and row["start_monotonic"] == item.start_monotonic
                        and row["end_monotonic"] == item.end_monotonic
                    )
                    if exact_duplicate:
                        # Resubmission of an already stored interval is
                        # idempotent; the INSERT below skips it.
                        continue
                    if (
                        item.start_monotonic < row["end_monotonic"]
                        and row["start_monotonic"] < item.end_monotonic
                    ):
                        conflicts.append(
                            {
                                "boot_id": boot_id,
                                "cgroup_path": cgroup_path,
                                "incoming": {
                                    "container_id": item.container_id,
                                    "start_monotonic": item.start_monotonic,
                                    "end_monotonic": item.end_monotonic,
                                },
                                "conflicts_with": {
                                    "stored_interval_id": row["id"],
                                    "container_id": row["container_id"],
                                    "start_monotonic": row["start_monotonic"],
                                    "end_monotonic": row["end_monotonic"],
                                },
                            }
                        )

            prior: ContainerIntervalInput | None = None
            for item in group_sorted:
                if prior is not None and item.start_monotonic < prior.end_monotonic:
                    conflicts.append(
                        {
                            "boot_id": boot_id,
                            "cgroup_path": cgroup_path,
                            "incoming": {
                                "container_id": item.container_id,
                                "start_monotonic": item.start_monotonic,
                                "end_monotonic": item.end_monotonic,
                            },
                            "conflicts_with": {
                                "stored_interval_id": None,
                                "container_id": prior.container_id,
                                "start_monotonic": prior.start_monotonic,
                                "end_monotonic": prior.end_monotonic,
                                "source": "same_batch",
                            },
                        }
                    )
                if prior is None or item.end_monotonic > prior.end_monotonic:
                    prior = item

        return conflicts

    # ---------------------------------------------------------------- queries
    def list_intervals(self, boot_id: str) -> list[IntervalView]:
        conn = self.connect()
        try:
            rows = conn.execute(
                """
                SELECT id, batch_id, boot_id, container_id, cgroup_path,
                       start_monotonic, end_monotonic
                FROM container_intervals
                WHERE boot_id = ?
                ORDER BY start_monotonic, id
                """,
                (boot_id,),
            ).fetchall()
        finally:
            conn.close()
        return [IntervalView(**dict(row)) for row in rows]

    def list_oom_kills(self, boot_id: str) -> list[dict[str, Any]]:
        conn = self.connect()
        try:
            rows = conn.execute(
                """
                SELECT journal_cursor, event_monotonic, task_memcg, oom_memcg,
                       is_global_oom, triggering_level, pid, process_name
                FROM oom_kills
                WHERE boot_id = ?
                ORDER BY event_monotonic, id
                """,
                (boot_id,),
            ).fetchall()
        finally:
            conn.close()
        return [dict(row) for row in rows]

    def diagnose(
        self,
        boot_id: str,
        from_monotonic: float,
        to_monotonic: float,
        status: str | None = None,
    ) -> tuple[DiagnosisSummary, list[Diagnosis]]:
        conn = self.connect()
        try:
            events = conn.execute(
                """
                SELECT journal_cursor, event_monotonic, task_memcg, oom_memcg,
                       is_global_oom, triggering_level, pid, process_name
                FROM oom_kills
                WHERE boot_id = ? AND event_monotonic >= ? AND event_monotonic < ?
                ORDER BY event_monotonic, id
                """,
                (boot_id, from_monotonic, to_monotonic),
            ).fetchall()

            diagnoses: list[Diagnosis] = []
            for event in events:
                interval = conn.execute(
                    """
                    SELECT id, container_id, cgroup_path, start_monotonic, end_monotonic
                    FROM container_intervals
                    WHERE boot_id = ? AND cgroup_path = ?
                      AND start_monotonic <= ? AND end_monotonic > ?
                    ORDER BY start_monotonic, id
                    LIMIT 1
                    """,
                    (
                        boot_id,
                        event["task_memcg"],
                        event["event_monotonic"],
                        event["event_monotonic"],
                    ),
                ).fetchone()

                if interval is None:
                    attribution_status = "pending_verification"
                    reason = "no_containing_interval"
                    container = None
                else:
                    attribution_status = "attributed"
                    reason = None
                    container = {
                        "container_id": interval["container_id"],
                        "cgroup_path": interval["cgroup_path"],
                        "start_monotonic": interval["start_monotonic"],
                        "end_monotonic": interval["end_monotonic"],
                        "interval_id": interval["id"],
                    }

                diagnoses.append(
                    Diagnosis(
                        journal_cursor=event["journal_cursor"],
                        event_monotonic=event["event_monotonic"],
                        task_memcg=event["task_memcg"],
                        oom_memcg=event["oom_memcg"],
                        is_global_oom=bool(event["is_global_oom"]),
                        triggering_level=event["triggering_level"],
                        attribution_status=attribution_status,
                        attribution_reason=reason,
                        container=container,
                        pid=event["pid"],
                        process_name=event["process_name"],
                    )
                )
        finally:
            conn.close()

        summary = DiagnosisSummary(
            total=len(diagnoses),
            attributed=sum(1 for d in diagnoses if d.attribution_status == "attributed"),
            pending_verification=sum(
                1 for d in diagnoses if d.attribution_status == "pending_verification"
            ),
            global_oom=sum(1 for d in diagnoses if d.is_global_oom),
        )
        if status is not None:
            diagnoses = [d for d in diagnoses if d.attribution_status == status]
        return summary, diagnoses
