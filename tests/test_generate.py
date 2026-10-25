import csv
import json
from collections import Counter

import pytest

from whoop_pipeline import config
from whoop_pipeline.ingest.api_json import API_FILES
from whoop_pipeline.ingest.csv_export import EXPORT_FILES
from whoop_pipeline.probe import field_stats
from whoop_pipeline.synthetic.generate import API_DIR_NAME, API_OVERLAP_CYCLES, generate

# The exact WHOOP export headers the staging models are written against.
EXPECTED_HEADERS = {
    "physiological_cycles.csv": [
        "Cycle start time", "Cycle end time", "Cycle timezone", "Recovery score %",
        "Resting heart rate (bpm)", "Heart rate variability (ms)", "Skin temp (celsius)",
        "Blood oxygen %", "Day Strain", "Energy burned (cal)", "Max HR (bpm)",
        "Average HR (bpm)", "Sleep onset", "Wake onset", "Sleep performance %",
        "Respiratory rate (rpm)", "Asleep duration (min)", "In bed duration (min)",
        "Light sleep duration (min)", "Deep (SWS) duration (min)", "REM duration (min)",
        "Awake duration (min)", "Sleep need (min)", "Sleep debt (min)", "Sleep efficiency %",
        "Sleep consistency %",
    ],
    "sleeps.csv": [
        "Cycle start time", "Cycle end time", "Cycle timezone", "Sleep onset", "Wake onset",
        "Sleep performance %", "Respiratory rate (rpm)", "Asleep duration (min)",
        "In bed duration (min)", "Light sleep duration (min)", "Deep (SWS) duration (min)",
        "REM duration (min)", "Awake duration (min)", "Sleep need (min)", "Sleep debt (min)",
        "Sleep efficiency %", "Sleep consistency %", "Nap",
    ],
    "workouts.csv": [
        "Cycle start time", "Cycle end time", "Cycle timezone", "Workout start time",
        "Workout end time", "Duration (min)", "Activity name", "Activity Strain",
        "Energy burned (cal)", "Max HR (bpm)", "Average HR (bpm)", "HR Zone 1 %",
        "HR Zone 2 %", "HR Zone 3 %", "HR Zone 4 %", "HR Zone 5 %", "GPS enabled",
    ],
}  # fmt: skip


@pytest.fixture(scope="module")
def sample(tmp_path_factory):
    out = tmp_path_factory.mktemp("sample")
    generate(out)
    return out


def _rows(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def _api(sample, kind):
    [path] = (sample / API_DIR_NAME / kind).glob("*.json")
    return json.loads(path.read_text())


def test_loader_expects_exactly_the_whoop_headers():
    assert EXPORT_FILES == EXPECTED_HEADERS


def test_writes_exact_headers(sample):
    for file_name, columns in EXPECTED_HEADERS.items():
        with open(sample / file_name, newline="") as f:
            assert next(csv.reader(f)) == columns


def test_values_stay_in_realistic_ranges(sample):
    for row in _rows(sample / "physiological_cycles.csv"):
        if row["Recovery score %"]:
            assert 1 <= int(row["Recovery score %"]) <= 99
            assert 0 <= float(row["Day Strain"]) <= 21
    for row in _rows(sample / "workouts.csv"):
        assert sum(int(row[f"HR Zone {n} %"]) for n in range(1, 6)) == 100
    for row in _rows(sample / "sleeps.csv"):
        stages = sum(
            int(row[c])
            for c in (
                "Light sleep duration (min)",
                "Deep (SWS) duration (min)",
                "REM duration (min)",
            )
        )
        assert stages == int(row["Asleep duration (min)"]) <= int(row["In bed duration (min)"])


def test_latest_cycle_is_in_progress_with_blank_scores(sample):
    cycles = _rows(sample / "physiological_cycles.csv")
    latest = cycles[-1]
    assert latest["Cycle end time"] == ""
    assert latest["Recovery score %"] == "" and latest["Day Strain"] == ""
    assert all(c["Cycle end time"] for c in cycles[:-1])


def test_includes_naps(sample):
    naps = [r for r in _rows(sample / "sleeps.csv") if r["Nap"] == "true"]
    assert naps
    assert all(r["Sleep performance %"] == "" and r["Sleep need (min)"] == "" for r in naps)


def test_oldest_rows_have_blank_skin_temp_and_blood_oxygen(sample):
    cycles = _rows(sample / "physiological_cycles.csv")
    assert cycles[0]["Skin temp (celsius)"] == "" and cycles[0]["Blood oxygen %"] == ""
    assert cycles[-2]["Skin temp (celsius)"] != ""


def test_some_days_have_two_workouts(sample):
    per_cycle = Counter(r["Cycle start time"] for r in _rows(sample / "workouts.csv"))
    assert 2 in per_cycle.values()


def test_timezone_changes(sample):
    zones = {r["Cycle timezone"] for r in _rows(sample / "physiological_cycles.csv")}
    assert {"UTC-05:00", "UTC-08:00"} <= zones


def test_one_completed_cycle_has_no_data_and_an_unrecognisable_timezone(sample):
    cycles = _rows(sample / "physiological_cycles.csv")
    odd = [c for c in cycles if not c["Cycle timezone"].startswith("UTC")]
    assert len(odd) == 1
    assert odd[0]["Cycle end time"] and not odd[0]["Recovery score %"]
    sleep_cycles = {r["Cycle start time"] for r in _rows(sample / "sleeps.csv")}
    assert odd[0]["Cycle start time"] not in sleep_cycles


def test_api_fixture_is_labelled_synthetic_and_overlaps_recent_cycles(sample):
    for kind, api_file in API_FILES.items():
        doc = _api(sample, kind)
        assert "SYNTHETIC" in doc["_note"]
        assert doc["endpoint"] == api_file.endpoint
    cycles = _api(sample, "cycles")["records"]
    assert len(cycles) == API_OVERLAP_CYCLES
    assert cycles[-1]["end"] is None and cycles[-1]["score"] is None
    assert any(s["nap"] for s in _api(sample, "sleeps")["records"])


def test_same_seed_gives_same_output(tmp_path):
    generate(tmp_path / "a", days=30, seed=7)
    generate(tmp_path / "b", days=30, seed=7)
    for path in (tmp_path / "a").rglob("*.*"):
        assert path.read_bytes() == (tmp_path / "b" / path.relative_to(tmp_path / "a")).read_bytes()


def test_committed_sample_data_matches_generator(sample):
    """sample_data/ must be exactly what the generator produces, i.e. fully synthetic."""
    generated = sorted(p.relative_to(sample) for p in sample.rglob("*.*"))
    committed_api = (config.SAMPLE_DATA_DIR / API_DIR_NAME).rglob("*.json")
    assert sorted(p.relative_to(config.SAMPLE_DATA_DIR) for p in committed_api) == [
        rel for rel in generated if rel.parts[0] == API_DIR_NAME
    ], "stale files in sample_data/api/; run `uv run whoop-pipeline generate-sample`"
    for rel in generated:
        assert (config.SAMPLE_DATA_DIR / rel).read_bytes() == (sample / rel).read_bytes(), (
            f"sample_data/{rel} differs from the generator; "
            "run `uv run whoop-pipeline generate-sample`"
        )


# Field paths in real WHOOP v2 responses, from `whoop-pipeline probe-api` on real data
# (Phase 4c, 2026-10-25). Names only; no values.
_REAL_API_FIELDS = {
    "cycles": """created_at end id score score.average_heart_rate score.kilojoule
        score.max_heart_rate score.strain score_state start step_count timezone_offset
        updated_at user_id""",
    "recoveries": """created_at cycle_id score score.hrv_rmssd_milli score.recovery_score
        score.resting_heart_rate score.skin_temp_celsius score.spo2_percentage
        score.user_calibrating score_state sleep_id updated_at user_id""",
    "sleeps": """created_at cycle_id end id nap score score.respiratory_rate
        score.sleep_consistency_percentage score.sleep_efficiency_percentage
        score.sleep_needed score.sleep_needed.baseline_milli
        score.sleep_needed.need_from_recent_nap_milli
        score.sleep_needed.need_from_recent_strain_milli
        score.sleep_needed.need_from_sleep_debt_milli score.sleep_performance_percentage
        score.stage_summary score.stage_summary.disturbance_count
        score.stage_summary.sleep_cycle_count score.stage_summary.total_awake_time_milli
        score.stage_summary.total_in_bed_time_milli
        score.stage_summary.total_light_sleep_time_milli
        score.stage_summary.total_no_data_time_milli
        score.stage_summary.total_rem_sleep_time_milli
        score.stage_summary.total_slow_wave_sleep_time_milli score_state start
        timezone_offset updated_at user_id v1_id""",
    "workouts": """created_at end id score score.altitude_change_meter
        score.altitude_gain_meter score.average_heart_rate score.distance_meter
        score.kilojoule score.max_heart_rate score.percent_recorded score.strain
        score.zone_durations score.zone_durations.zone_five_milli
        score.zone_durations.zone_four_milli score.zone_durations.zone_one_milli
        score.zone_durations.zone_three_milli score.zone_durations.zone_two_milli
        score.zone_durations.zone_zero_milli score_state sport_id sport_name start
        timezone_offset updated_at user_id v1_id""",
}


def test_api_fixture_has_exactly_the_real_whoop_fields(sample):
    for kind, fields in _REAL_API_FIELDS.items():
        payloads = (json.dumps(r) for r in _api(sample, kind)["records"])
        _, stats = field_stats(payloads)
        assert set(stats) - {"$"} == {f"$.{f}" for f in fields.split()}, kind


def test_api_no_data_cycle_looks_like_real_data(sample):
    odd = [c for c in _api(sample, "cycles")["records"] if c["timezone_offset"][0] not in "+-"]
    assert len(odd) == 1
    assert odd[0]["score_state"] == "SCORED" and odd[0]["score"]["max_heart_rate"] == 0
    recovered = {r["cycle_id"] for r in _api(sample, "recoveries")["records"]}
    assert odd[0]["id"] not in recovered
