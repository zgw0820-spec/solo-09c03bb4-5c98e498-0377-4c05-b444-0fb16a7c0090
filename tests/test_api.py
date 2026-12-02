"""Tests for the OOM diagnosis API.

Run with:  python -m pytest -q
"""

from __future__ import annotations

import sqlite3
import threading
import time

import pytest
from fastapi.testclient import TestClient

from app.main import create_app

BOOT = "b7f2c1a0-aa11-4c3d-9e2f-1234567890ab"


@pytest.fixture()
def client(tmp_path):
    app = create_app(str(tmp_path / "test.sqlite3"))
    with TestClient(app) as c:
        yield c


def kill(cursor: str, t: float, task_memcg: str = "/kubepods/pod1/ctr-a",
         oom_memcg: str | None = "/kubepods/pod1", boot: str = BOOT) -> dict:
    return {
        "boot_id": boot,
        "journal_cursor": cursor,
        "event_monotonic": t,
        "task_memcg": task_memcg,
        "oom_memcg": oom_memcg,
        "pid": 4242,
        "process_name": "java",
    }


def interval(container: str, cgroup: str, start: float, end: float,
             boot: str = BOOT) -> dict:
    return {
        "boot_id": boot,
        "container_id": container,
        "cgroup_path": cgroup,
        "start_monotonic": start,
        "end_monotonic": end,
    }


def post_kills(client, entries):
    return client.post("/api/v1/oom-kills", json={"entries": entries})


def post_intervals(client, items):
    return client.post("/api/v1/intervals", json={"intervals": items})


def diagnose(client, boot=BOOT, frm=0, to=10_000, status=None):
    params = {"from": frm, "to": to}
    if status:
        params["status"] = status
    return client.get(f"/api/v1/boots/{boot}/diagnoses", params=params)


# --------------------------------------------------------------------- ingest
def test_oom_kill_dedupe_by_journal_cursor(client):
    payload = [kill("c1", 100), kill("c2", 200), kill("c1", 100)]
    resp = post_kills(client, payload)
    assert resp.status_code == 201
    body = resp.json()
    assert body["received"] == 3
    assert body["inserted"] == 2
    assert body["duplicates"] == 1
    assert body["duplicated_cursors"] == ["c1"]

    # Re-reading the very same journal excerpt is fully idempotent.
    again = post_kills(client, payload).json()
    assert again["inserted"] == 0
    assert again["duplicates"] == 3
    assert client.get(f"/api/v1/boots/{BOOT}/oom-kills").json()["count"] == 2


def test_same_cursor_on_different_boots_is_distinct(client):
    post_kills(client, [kill("c1", 10), kill("c1", 10, boot="other-boot")])
    assert client.get(f"/api/v1/boots/{BOOT}/oom-kills").json()["count"] == 1
    assert client.get("/api/v1/boots/other-boot/oom-kills").json()["count"] == 1


def test_task_memcg_and_path_are_normalized(client):
    resp = post_kills(client, [kill("c1", 10, task_memcg="//kubepods//pod1/ctr-a/")])
    assert resp.status_code == 201
    rows = client.get(f"/api/v1/boots/{BOOT}/oom-kills").json()["oom_kills"]
    assert rows[0]["task_memcg"] == "/kubepods/pod1/ctr-a"


def test_ingest_rejects_invalid_interval(client):
    bad = interval("ctr-a", "/p/a", 10, 10)
    assert post_intervals(client, [bad]).status_code == 422
    bad_path = interval("ctr-a", "relative/path", 10, 20)
    assert post_intervals(client, [bad_path]).status_code == 422


# -------------------------------------------------------------- attribution
def test_attribution_uses_task_memcg_and_time(client):
    post_intervals(client, [
        interval("ctr-old", "/p/a", 100, 200),
        interval("ctr-new", "/p/a", 300, 400),
    ])
    post_kills(client, [
        kill("k-old", 150, task_memcg="/p/a"),
        kill("k-new", 350, task_memcg="/p/a"),
    ])
    body = diagnose(client).json()
    by_cursor = {d["journal_cursor"]: d for d in body["diagnoses"]}
    assert by_cursor["k-old"]["container"]["container_id"] == "ctr-old"
    assert by_cursor["k-new"]["container"]["container_id"] == "ctr-new"
    assert body["summary"] == {
        "total": 2, "attributed": 2, "pending_verification": 0, "global_oom": 0,
    }


def test_interval_is_half_open_start_inclusive_end_exclusive(client):
    post_intervals(client, [interval("ctr-a", "/p/a", 100, 200)])
    post_kills(client, [
        kill("at-start", 100, task_memcg="/p/a"),
        kill("at-end", 200, task_memcg="/p/a"),
    ])
    body = diagnose(client).json()
    by_cursor = {d["journal_cursor"]: d for d in body["diagnoses"]}
    assert by_cursor["at-start"]["attribution_status"] == "attributed"
    assert by_cursor["at-end"]["attribution_status"] == "pending_verification"
    assert by_cursor["at-end"]["attribution_reason"] == "no_containing_interval"
    assert by_cursor["at-end"]["container"] is None


def test_event_outside_interval_is_pending(client):
    post_intervals(client, [interval("ctr-a", "/p/a", 100, 200)])
    post_kills(client, [kill("k1", 250, task_memcg="/p/a")])
    item = diagnose(client).json()["diagnoses"][0]
    assert item["attribution_status"] == "pending_verification"
    assert item["container"] is None


def test_attribution_requires_matching_cgroup_path(client):
    post_intervals(client, [interval("ctr-a", "/p/a", 100, 200)])
    post_kills(client, [kill("k1", 150, task_memcg="/p/b")])
    assert diagnose(client).json()["diagnoses"][0]["attribution_status"] == (
        "pending_verification"
    )


def test_path_reuse_selects_container_by_time(client):
    """Same cgroup path reused by three containers across the boot."""
    post_intervals(client, [
        interval("ctr-1", "/p/reused", 10, 20),
        interval("ctr-2", "/p/reused", 20, 30),
        interval("ctr-3", "/p/reused", 30, 40),
    ])
    post_kills(client, [
        kill("k1", 15, task_memcg="/p/reused"),
        kill("k2", 29.9, task_memcg="/p/reused"),
        kill("k3", 30, task_memcg="/p/reused"),
    ])
    by_cursor = {d["journal_cursor"]: d for d in diagnose(client).json()["diagnoses"]}
    assert by_cursor["k1"]["container"]["container_id"] == "ctr-1"
    assert by_cursor["k2"]["container"]["container_id"] == "ctr-2"
    assert by_cursor["k3"]["container"]["container_id"] == "ctr-3"


def test_path_reuse_intervals_on_different_boots_do_not_conflict(client):
    a = post_intervals(client, [interval("ctr-a", "/p/a", 100, 200)])
    b = post_intervals(client, [interval("ctr-b", "/p/a", 100, 200, boot="boot-2")])
    assert a.status_code == 201 and b.status_code == 201


def test_overlapping_different_paths_on_same_boot_allowed(client):
    resp = post_intervals(client, [
        interval("ctr-a", "/p/a", 100, 200),
        interval("ctr-b", "/p/b", 150, 250),
    ])
    assert resp.status_code == 201


# ---------------------------------------------------------- triggering level
def test_oom_memcg_cgroup_is_triggering_level(client):
    post_kills(client, [kill("k1", 10, oom_memcg="/kubepods/pod1/")])
    item = client.get(f"/api/v1/boots/{BOOT}/oom-kills").json()["oom_kills"][0]
    assert item["is_global_oom"] == 0
    assert item["triggering_level"] == "/kubepods/pod1"
    diag = diagnose(client).json()["diagnoses"][0]
    assert diag["triggering_level"] == "/kubepods/pod1"
    assert diag["is_global_oom"] is False


@pytest.mark.parametrize("marker", [None, "", "/", "global", "node"])
def test_global_oom_is_reported_at_node_level(client, marker):
    post_kills(client, [kill("k1", 10, oom_memcg=marker)])
    body = diagnose(client).json()
    assert body["summary"]["global_oom"] == 1
    assert body["diagnoses"][0]["triggering_level"] == "node"
    assert body["diagnoses"][0]["is_global_oom"] is True


# --------------------------------------------------------------- late backfill
def test_late_backfill_updates_attribution_from_pending(client):
    post_kills(client, [kill("k1", 500, task_memcg="/p/late")])

    before = diagnose(client).json()
    assert before["diagnoses"][0]["attribution_status"] == "pending_verification"
    assert before["summary"]["pending_verification"] == 1

    post_intervals(client, [interval("ctr-late", "/p/late", 480, 520)])

    after = diagnose(client).json()
    assert after["diagnoses"][0]["attribution_status"] == "attributed"
    assert after["diagnoses"][0]["container"]["container_id"] == "ctr-late"
    assert after["summary"]["attributed"] == 1
    assert after["summary"]["pending_verification"] == 0


def test_backfill_does_not_retroactively_change_unrelated_results(client):
    post_intervals(client, [interval("ctr-a", "/p/a", 100, 200)])
    post_kills(client, [
        kill("k-a", 150, task_memcg="/p/a"),
        kill("k-b", 300, task_memcg="/p/b"),
    ])
    post_intervals(client, [interval("ctr-b", "/p/b", 250, 350)])
    by_cursor = {d["journal_cursor"]: d for d in diagnose(client).json()["diagnoses"]}
    assert by_cursor["k-a"]["container"]["container_id"] == "ctr-a"
    assert by_cursor["k-b"]["container"]["container_id"] == "ctr-b"


# ------------------------------------------------------------ conflict reject
def test_overlapping_interval_batch_is_rejected_atomically(client):
    post_intervals(client, [interval("ctr-1", "/p/a", 100, 200)])

    resp = post_intervals(client, [
        interval("ctr-2", "/p/a", 150, 180),
        interval("ctr-3", "/p/b", 10, 20),  # unrelated, would be fine alone
    ])
    assert resp.status_code == 409
    body = resp.json()
    assert body["applied"] is False
    assert body["conflicts"][0]["boot_id"] == BOOT
    assert body["conflicts"][0]["cgroup_path"] == "/p/a"
    assert body["conflicts"][0]["conflicts_with"]["container_id"] == "ctr-1"

    listed = client.get(f"/api/v1/boots/{BOOT}/intervals").json()
    assert listed["count"] == 1
    assert listed["intervals"][0]["container_id"] == "ctr-1"


def test_overlap_inside_single_batch_is_rejected(client):
    resp = post_intervals(client, [
        interval("ctr-1", "/p/a", 100, 200),
        interval("ctr-2", "/p/a", 199.5, 300),
    ])
    assert resp.status_code == 409
    assert client.get(f"/api/v1/boots/{BOOT}/intervals").json()["count"] == 0


def test_adjacent_intervals_do_not_conflict(client):
    resp = post_intervals(client, [
        interval("ctr-1", "/p/a", 100, 200),
        interval("ctr-2", "/p/a", 200, 300),
    ])
    assert resp.status_code == 201


def test_rejected_batch_preserves_previous_query_results(client):
    post_intervals(client, [interval("ctr-1", "/p/a", 100, 200)])
    post_kills(client, [kill("k1", 150, task_memcg="/p/a")])
    snapshot = diagnose(client).json()

    post_intervals(client, [interval("ctr-x", "/p/a", 150, 160)])
    assert diagnose(client).json() == snapshot


def test_exact_duplicate_resubmission_is_idempotent_not_conflict(client):
    item = interval("ctr-1", "/p/a", 100, 200)
    assert post_intervals(client, [item]).status_code == 201
    resp = post_intervals(client, [item])
    assert resp.status_code == 201
    assert resp.json()["created"] == 0
    assert resp.json()["duplicates"] == 1
    assert client.get(f"/api/v1/boots/{BOOT}/intervals").json()["count"] == 1


def test_exact_duplicate_does_not_mask_a_conflict_in_same_batch(client):
    stored = interval("ctr-1", "/p/a", 100, 200)
    post_intervals(client, [stored])
    resp = post_intervals(client, [
        stored,  # idempotent on its own
        interval("ctr-2", "/p/a", 150, 180),  # genuine overlap
    ])
    assert resp.status_code == 409
    listed = client.get(f"/api/v1/boots/{BOOT}/intervals").json()
    assert listed["count"] == 1


def test_conflicts_use_normalized_paths(client):
    post_intervals(client, [interval("ctr-1", "/p/a", 100, 200)])
    resp = post_intervals(client, [interval("ctr-2", "//p//a/", 150, 180)])
    assert resp.status_code == 409


# ------------------------------------------------------------------ querying
def test_window_is_half_open_and_scoped_to_boot(client):
    post_kills(client, [
        kill("k1", 100),
        kill("k2", 200),
        kill("k3", 300),
        kill("k-other", 150, boot="another-boot"),
    ])
    body = diagnose(client, frm=100, to=300).json()
    assert [d["journal_cursor"] for d in body["diagnoses"]] == ["k1", "k2"]
    assert body["window_inclusive_start"] is True
    assert body["window_inclusive_end"] is False


def test_status_filter_keeps_full_window_summary(client):
    post_intervals(client, [interval("ctr-a", "/p/a", 100, 200)])
    post_kills(client, [
        kill("ok", 150, task_memcg="/p/a"),
        kill("missing", 500, task_memcg="/p/b"),
    ])
    body = diagnose(client, status="pending_verification").json()
    assert [d["journal_cursor"] for d in body["diagnoses"]] == ["missing"]
    assert body["summary"]["total"] == 2
    assert body["summary"]["attributed"] == 1


def test_invalid_window_rejected(client):
    resp = client.get(f"/api/v1/boots/{BOOT}/diagnoses", params={"from": 10, "to": 10})
    assert resp.status_code == 422


def test_reads_see_committed_results_during_backfill(client, tmp_path):
    """A writer holding an open transaction must not block readers (WAL)."""
    post_intervals(client, [interval("ctr-a", "/p/a", 100, 200)])
    post_kills(client, [kill("k1", 150, task_memcg="/p/a")])

    db_file = tmp_path / "test.sqlite3"
    writer = sqlite3.connect(str(db_file), timeout=5, isolation_level=None)
    try:
        writer.execute("BEGIN IMMEDIATE")
        writer.execute(
            "INSERT INTO container_intervals "
            "(batch_id, boot_id, container_id, cgroup_path, start_monotonic, "
            " end_monotonic, received_at) VALUES ('manual', ?, 'ctr-b', '/p/b', "
            " 300, 400, 'now')",
            (BOOT,),
        )
        # Uncommitted backfill is invisible, but the request still succeeds.
        body = diagnose(client).json()
        assert body["summary"]["attributed"] == 1
        assert body["diagnoses"][0]["container"]["container_id"] == "ctr-a"

        writer.execute("ROLLBACK")
    finally:
        writer.close()


def test_concurrent_readers_during_interval_writes(client):
    post_intervals(client, [
        interval(f"ctr-{i}", "/p/a", i * 10, i * 10 + 5) for i in range(10)
    ])
    errors: list[Exception] = []

    def reader() -> None:
        try:
            for _ in range(20):
                assert diagnose(client).status_code == 200
        except Exception as exc:  # pragma: no cover - failure path
            errors.append(exc)

    threads = [threading.Thread(target=reader) for _ in range(4)]
    for t in threads:
        t.start()
    # Keep writes flowing while readers run.
    for i in range(10, 20):
        post_intervals(client, [interval(f"ctr-{i}", "/p/a", i * 10, i * 10 + 5)])
        time.sleep(0.005)
    for t in threads:
        t.join()
    assert not errors
