"""Tests for cgroup v2 memory.pressure (PSI full-line) backfill and assessment.

Run with:  python -m pytest -q tests/test_pressure.py
"""

from __future__ import annotations

import sqlite3
import threading

import pytest
from fastapi.testclient import TestClient

from app.main import create_app

BOOT = "boot-psi"
CGROUP = "/kubepods/pod-psi/ctr-1"


@pytest.fixture()
def client(tmp_path):
    app = create_app(str(tmp_path / "test.sqlite3"))
    with TestClient(app) as c:
        yield c


def sample(t_us: int, full_us: int, cgroup: str = CGROUP, boot: str = BOOT) -> dict:
    return {
        "boot_id": boot,
        "cgroup_path": cgroup,
        "sampled_monotonic_us": t_us,
        "full_total_us": full_us,
    }


def post_samples(client, samples):
    return client.post(
        "/api/v1/memory-pressure/samples", json={"samples": samples}
    )


def make_interval(client, start_s: float = 1.0, end_s: float = 2.0,
                  cgroup: str = CGROUP, boot: str = BOOT) -> int:
    resp = client.post(
        "/api/v1/intervals",
        json={
            "intervals": [
                {
                    "boot_id": boot,
                    "container_id": "ctr-psi",
                    "cgroup_path": cgroup,
                    "start_monotonic": start_s,
                    "end_monotonic": end_s,
                }
            ]
        },
    )
    assert resp.status_code == 201
    return resp.json()["created_ids"][0]


def assess(client, interval_id: int, frm: int, to: int, threshold: float = 0.1,
           boot: str = BOOT):
    return client.post(
        "/api/v1/memory-pressure/assessments",
        json={
            "boot_id": boot,
            "interval_id": interval_id,
            "from_monotonic_us": frm,
            "to_monotonic_us": to,
            "threshold_ratio": threshold,
        },
    )


# --------------------------------------------------------------------- ingest
def test_samples_accepted_before_interval_exists(client):
    """Samples-first workflow: no interval needed at ingest time."""
    resp = post_samples(client, [
        sample(1_100_000, 0),
        sample(1_300_000, 200_000),  # 200ms of full stall over 200ms
    ])
    assert resp.status_code == 201
    assert resp.json()["inserted"] == 2
    interval_id = make_interval(client)
    body = assess(
        client, interval_id, 1_100_000, 1_300_000, threshold=0.5
    ).json()
    assert body["verdict"] == "reached"
    assert body["stall_min_us"] == 200_000
    assert body["stall_max_us"] == 200_000
    assert body["samples_used"] == 2


def test_sample_path_is_normalized_and_deduped(client):
    resp = post_samples(client, [sample(1_000_000, 10, cgroup="//kubepods//pod-psi/ctr-1/")])
    assert resp.status_code == 201
    rows = client.get(
        f"/api/v1/boots/{BOOT}/memory-pressure/samples"
    ).json()["samples"]
    assert rows[0]["cgroup_path"] == CGROUP

    again = post_samples(client, [sample(1_000_000, 999)])
    assert again.status_code == 201
    body = again.json()
    assert body["inserted"] == 0
    assert body["duplicates"] == 1
    assert body["duplicated_keys"] == [f"{CGROUP}@1000000"]
    # The original reading is not rewritten.
    rows = client.get(
        f"/api/v1/boots/{BOOT}/memory-pressure/samples"
    ).json()["samples"]
    assert rows[0]["full_total_us"] == 10


def test_sample_validation_rejects_bad_inputs(client):
    bad_path = post_samples(client, [sample(1, 1, cgroup="relative/path")])
    assert bad_path.status_code == 422
    negative = post_samples(client, [sample(-1, 1)])
    assert negative.status_code == 422
    negative_total = post_samples(client, [sample(1, -1)])
    assert negative_total.status_code == 422
    empty = client.post("/api/v1/memory-pressure/samples", json={"samples": []})
    assert empty.status_code == 422


def test_samples_on_different_boots_are_distinct(client):
    post_samples(client, [sample(1_000_000, 10), sample(1_000_000, 10, boot="other")])
    assert (
        client.get(f"/api/v1/boots/{BOOT}/memory-pressure/samples").json()["count"]
        == 1
    )
    assert (
        client.get("/api/v1/boots/other/memory-pressure/samples").json()["count"]
        == 1
    )


# --------------------------------------------------------------- assessment 404/422
def test_assessment_unknown_interval_is_404(client):
    resp = assess(client, 999, 1_100_000, 1_200_000)
    assert resp.status_code == 404


def test_assessment_interval_of_other_boot_is_404(client):
    interval_id = make_interval(client)
    resp = assess(client, interval_id, 1_100_000, 1_200_000, boot="other-boot")
    assert resp.status_code == 404


def test_assessment_window_outside_interval_is_422(client):
    interval_id = make_interval(client)
    # Starts before the run interval.
    resp = assess(client, interval_id, 900_000, 1_200_000)
    assert resp.status_code == 422
    # Ends after the run interval.
    resp = assess(client, interval_id, 1_500_000, 2_100_000)
    assert resp.status_code == 422
    # Empty / backwards windows are rejected at model level.
    resp = assess(client, interval_id, 1_200_000, 1_200_000)
    assert resp.status_code == 422


def test_assessment_threshold_bounds_validated(client):
    interval_id = make_interval(client)
    resp = client.post(
        "/api/v1/memory-pressure/assessments",
        json={
            "boot_id": BOOT,
            "interval_id": interval_id,
            "from_monotonic_us": 1_100_000,
            "to_monotonic_us": 1_200_000,
            "threshold_ratio": 0.0,
        },
    )
    assert resp.status_code == 422
    resp = assess(client, interval_id, 1_100_000, 1_200_000, threshold=1.5)
    assert resp.status_code == 422


# ------------------------------------------------------------- bound semantics
def test_window_fully_inside_one_span_uses_adjacent_constraints(client):
    """Pair (1.0s, 0) -> (2.0s, 400ms); window is the middle half [1.25, 1.75)."""
    interval_id = make_interval(client)
    post_samples(client, [sample(1_000_000, 0), sample(2_000_000, 400_000)])

    body = assess(client, interval_id, 1_250_000, 1_750_000, threshold=0.5).json()
    # dt=1_000_000, dv=400_000, overlap=500_000, outside=500_000.
    assert body["stall_min_us"] == 0                      # max(0, 400k-500k)
    assert body["stall_max_us"] == 400_000                # min(400k, 500k)
    assert body["unknown_elapsed_us"] == 0
    assert body["unknown_segments"] == []
    assert body["ratio_lower_bound"] == 0.0
    assert body["ratio_upper_bound"] == pytest.approx(0.8)
    # 0.5 sits between the bounds: neither reached nor disproved.
    assert body["verdict"] == "insufficient_evidence"
    assert body["samples_used"] == 2


def test_reached_verdict_when_lower_bound_meets_threshold(client):
    """900ms of stall between two readings; a 300ms window forces >=200ms."""
    interval_id = make_interval(client)
    post_samples(client, [sample(1_000_000, 0), sample(2_000_000, 900_000)])
    body = assess(client, interval_id, 1_700_000, 2_000_000, threshold=0.5).json()
    # dt=1_000_000, dv=900_000, overlap=300_000, outside=700_000
    # min = max(0, 900k-700k)=200k => lower ratio 200k/300k = 0.666...
    assert body["stall_min_us"] == 200_000
    assert body["stall_max_us"] == 300_000
    assert body["ratio_lower_bound"] == pytest.approx(2 / 3)
    assert body["verdict"] == "reached"


def test_below_verdict_when_upper_bound_under_threshold(client):
    interval_id = make_interval(client)
    post_samples(client, [sample(1_000_000, 0), sample(2_000_000, 50_000)])
    body = assess(client, interval_id, 1_000_000, 2_000_000, threshold=0.1).json()
    # Whole span covered: exact 5% ratio; upper 0.05 < 0.1 => below.
    assert body["stall_min_us"] == 50_000
    assert body["stall_max_us"] == 50_000
    assert body["verdict"] == "below"


def test_threshold_comparison_is_inclusive(client):
    interval_id = make_interval(client)
    post_samples(client, [sample(1_000_000, 0), sample(2_000_000, 100_000)])
    # Exact 10% ratio; lower == threshold => reached, not insufficient.
    body = assess(client, interval_id, 1_000_000, 2_000_000, threshold=0.1).json()
    assert body["ratio_lower_bound"] == pytest.approx(0.1)
    assert body["verdict"] == "reached"


def test_uncovered_parts_are_unknown_and_drive_evidence_gap(client):
    interval_id = make_interval(client)
    # Samples cover only [1.2s, 1.8s]; the window spans the whole run.
    post_samples(client, [sample(1_200_000, 0), sample(1_800_000, 10_000)])
    body = assess(client, interval_id, 1_000_000, 2_000_000, threshold=0.5).json()
    reasons = {(s["reason"], s["from_monotonic_us"], s["to_monotonic_us"])
               for s in body["unknown_segments"]}
    assert ("uncovered", 1_000_000, 1_200_000) in reasons
    assert ("uncovered", 1_800_000, 2_000_000) in reasons
    assert body["unknown_elapsed_us"] == 400_000
    assert body["stall_min_us"] == 10_000
    # Max includes the fully unknown parts.
    assert body["stall_max_us"] == 410_000
    # Upper ratio 0.41 straddles a 0.3 threshold: cannot confirm or rule out.
    body = assess(client, interval_id, 1_000_000, 2_000_000, threshold=0.3).json()
    assert body["verdict"] == "insufficient_evidence"
    assert body["samples_used"] == 2


def test_no_samples_at_all_is_fully_unknown(client):
    interval_id = make_interval(client)
    body = assess(client, interval_id, 1_000_000, 2_000_000, threshold=0.1).json()
    assert body["verdict"] == "insufficient_evidence"
    assert body["stall_min_us"] == 0
    assert body["stall_max_us"] == 1_000_000
    assert body["unknown_elapsed_us"] == 1_000_000
    assert body["unknown_segments"][0]["reason"] == "uncovered"
    assert body["samples_used"] == 0
    assert body["evidence_batch_high_watermark"] == ""


def test_counter_regression_marks_span_unknown(client):
    interval_id = make_interval(client)
    post_samples(client, [
        sample(1_000_000, 500_000),
        sample(1_500_000, 400_000),  # full total went backwards
        sample(2_000_000, 450_000),
    ])
    body = assess(client, interval_id, 1_000_000, 2_000_000, threshold=0.1).json()
    assert body["unknown_elapsed_us"] == 500_000
    regressed = [s for s in body["unknown_segments"]
                 if s["reason"] == "counter_regressed"]
    assert len(regressed) == 1
    assert (regressed[0]["from_monotonic_us"], regressed[0]["to_monotonic_us"]) == (
        1_000_000,
        1_500_000,
    )
    # The healthy second pair still contributes its exact increment.
    assert body["stall_min_us"] == 50_000
    assert body["stall_max_us"] == 550_000
    assert body["verdict"] == "insufficient_evidence"


def test_increment_larger_than_elapsed_marks_span_unknown(client):
    interval_id = make_interval(client)
    post_samples(client, [
        sample(1_000_000, 0),
        sample(1_500_000, 800_000),  # 800ms of stall in 500ms: impossible
        sample(2_000_000, 810_000),
    ])
    body = assess(client, interval_id, 1_000_000, 2_000_000, threshold=0.1).json()
    bad = [s for s in body["unknown_segments"]
           if s["reason"] == "increment_exceeds_elapsed"]
    assert len(bad) == 1
    assert (bad[0]["from_monotonic_us"], bad[0]["to_monotonic_us"]) == (
        1_000_000,
        1_500_000,
    )
    assert body["stall_min_us"] == 10_000


def test_partial_window_clips_anomaly_to_overlap(client):
    interval_id = make_interval(client)
    post_samples(client, [
        sample(1_000_000, 0),
        sample(1_500_000, 800_000),  # impossible pair
    ])
    # Window only clips the second half of the anomalous span.
    body = assess(client, interval_id, 1_250_000, 1_500_000, threshold=0.1).json()
    assert body["unknown_elapsed_us"] == 250_000
    assert body["unknown_segments"][0]["reason"] == (
        "increment_exceeds_elapsed"
    )
    assert body["stall_max_us"] == 250_000


# ------------------------------------------------------------- boot scoping
def test_assessment_uses_only_samples_of_this_run(client):
    """A reused path: samples outside the run must not bracket its windows."""
    interval_id = make_interval(client, start_s=10.0, end_s=11.0)
    # Stale readings from a previous container incarnation on the same path,
    # plus readings of a later incarnation.
    post_samples(client, [
        sample(9_000_000, 0),
        sample(9_900_000, 900_000),
        sample(11_100_000, 5_000),
        sample(11_500_000, 9_000),
    ])
    body = assess(client, interval_id, 10_000_000, 11_000_000, threshold=0.1).json()
    assert body["samples_used"] == 0
    assert body["unknown_segments"][0]["reason"] == "uncovered"
    assert body["verdict"] == "insufficient_evidence"

    # Same boot, different cgroup path: also excluded.
    post_samples(client, [sample(10_000_000, 0, cgroup="/other/path"),
                          sample(11_000_000, 500_000, cgroup="/other/path")])
    body = assess(client, interval_id, 10_000_000, 11_000_000, threshold=0.1).json()
    assert body["samples_used"] == 0


def test_same_path_other_boot_samples_are_excluded(client):
    interval_id = make_interval(client)
    post_samples(client, [
        sample(1_000_000, 0, boot="other-boot"),
        sample(2_000_000, 900_000, boot="other-boot"),
    ])
    body = assess(client, interval_id, 1_000_000, 2_000_000, threshold=0.1).json()
    assert body["samples_used"] == 0
    assert body["verdict"] == "insufficient_evidence"


# ------------------------------------------------------------- late backfill
def test_backfilled_samples_change_future_assessments(client):
    interval_id = make_interval(client)
    before = assess(client, interval_id, 1_000_000, 2_000_000, threshold=0.1).json()
    assert before["verdict"] == "insufficient_evidence"

    post_samples(client, [sample(1_000_000, 0), sample(2_000_000, 200_000)])
    after = assess(client, interval_id, 1_000_000, 2_000_000, threshold=0.1).json()
    assert after["verdict"] == "reached"
    assert after["stall_min_us"] == 200_000
    assert after["evidence_batch_high_watermark"] != ""


def test_concurrent_backfill_during_assessments_never_mixes_snapshots(
    client, tmp_path
):
    """Assessments always see one committed snapshot; uncommitted rows invisible."""
    interval_id = make_interval(client)
    post_samples(client, [sample(1_000_000, 0), sample(2_000_000, 10_000)])

    db_file = tmp_path / "test.sqlite3"
    writer = sqlite3.connect(str(db_file), timeout=5, isolation_level=None)
    errors: list[Exception] = []
    try:
        writer.execute("BEGIN IMMEDIATE")
        writer.execute(
            "INSERT INTO pressure_batches (batch_id, received, applied, created_at) "
            "VALUES ('held-open', 1, 1, 'now')"
        )
        writer.execute(
            "INSERT INTO memory_pressure_samples (batch_id, boot_id, cgroup_path, "
            "sampled_monotonic_us, full_total_us, received_at) VALUES "
            "('held-open', ?, ?, 1500000, 999000, 'now')",
            (BOOT, CGROUP),
        )

        def reader() -> None:
            try:
                for _ in range(20):
                    body = assess(
                        client, interval_id, 1_000_000, 2_000_000, threshold=0.5
                    ).json()
                    # The uncommitted 999ms stall must never appear.
                    assert body["stall_max_us"] <= 10_000
                    assert body["verdict"] == "below"
            except Exception as exc:  # pragma: no cover - failure path
                errors.append(exc)

        threads = [threading.Thread(target=reader) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert not errors
        writer.execute("ROLLBACK")
    finally:
        writer.close()

    # After commit of a real backfill, the new evidence is used.
    post_samples(client, [sample(1_100_000, 100_000)])
    body = assess(client, interval_id, 1_000_000, 1_100_000, threshold=0.5).json()
    # The new pair forces all 100ms of stall into the 100ms window: reached.
    assert body["stall_min_us"] == 100_000
    assert body["verdict"] == "reached"


def test_multi_pair_sums_and_window_boundary_half_open(client):
    """Window [from, to): a sample exactly at `to` brackets but is excluded inside."""
    interval_id = make_interval(client)
    post_samples(client, [
        sample(1_000_000, 0),
        sample(1_500_000, 100_000),
        sample(2_000_000, 300_000),
    ])
    body = assess(client, interval_id, 1_000_000, 1_500_000, threshold=0.1).json()
    # Only the first pair intersects; the sample at 1.5s brackets the end.
    assert body["stall_min_us"] == 100_000
    assert body["stall_max_us"] == 100_000
    assert body["samples_used"] == 2
    assert body["window_elapsed_us"] == 500_000
