import json

import duckdb

from whoop_pipeline import probe
from whoop_pipeline.probe import field_stats, shape

MARKER = "LEAKCHECK4242"


def test_shape_hides_digits_and_letters():
    assert shape("2026-10-25T18:30:00.000Z") == "9999-99-99A99:99:99.999A"
    assert shape("-05:00") == "-99:99"
    assert shape("1b4e28ba-2fa1-11d2-883f-0016d3cca427") == "<uuid>"


def test_many_different_shapes_are_counted_not_listed():
    payloads = [json.dumps({"code": f"{'A' * n}1"}) for n in range(1, 13)]
    _, stats = field_stats(payloads)
    assert probe._describe(stats["$.code"]).endswith("varied (12 shapes, not shown)")


def test_field_stats_counts_paths_types_and_nulls():
    payloads = [
        json.dumps({"id": 1, "score": {"strain": 9.5}, "start": "2026-10-25T18:30:00Z"}),
        json.dumps({"id": 2, "score": None, "start": "2026-10-26T18:30:00Z"}),
    ]
    records, stats = field_stats(payloads)
    assert records == 2
    assert stats["$.id"].present == 2 and stats["$.id"].types == {"number": 2}
    assert stats["$.score"].nulls == 1
    assert stats["$.score.strain"].present == 1
    assert stats["$.start"].shapes == {"9999-99-99A99:99:99A": 2}


def _db(tmp_path):
    db = tmp_path / "probe.duckdb"
    con = duckdb.connect(str(db))
    con.execute("CREATE SCHEMA raw")
    con.execute("CREATE SCHEMA marts")
    payload = {
        "start": "2026-10-25T04:00:00.000Z",
        "score_state": "SCORED",
        "note": f"{MARKER} text",
        "code": f"A{MARKER}",
        f"{MARKER}_odd key": 4242424,
        "score": {"average_heart_rate": 4242424},
    }
    for table in ("api_cycles", "api_recoveries", "api_sleeps", "api_workouts"):
        con.execute(f"CREATE TABLE raw.{table} (payload JSON)")
    con.execute("INSERT INTO raw.api_cycles VALUES (?)", [json.dumps(payload)])
    con.execute(
        """CREATE TABLE marts.fct_cycles AS SELECT
            'api' AS source, false AS is_in_progress, NULL::VARCHAR AS tz_offset,
            false AS tz_offset_is_inferred, NULL::TIMESTAMP AS sleep_start_at_utc,
            TIMESTAMP '2026-10-25 04:00' AS cycle_start_at_utc, NULL::DATE AS cycle_date,
            NULL::DOUBLE AS recovery_score_pct, NULL::DOUBLE AS resting_hr_bpm,
            NULL::DOUBLE AS hrv_ms, 0.0 AS day_strain, 0.0 AS max_hr_bpm,
            4242424.0 AS avg_hr_bpm"""
    )
    con.close()
    return db


def test_probe_profiles_failing_rows_without_values(tmp_path, caplog):
    caplog.set_level("INFO")
    probe.probe_api(_db(tmp_path))
    text = caplog.text
    assert "SCORED=1" in text
    assert "1 of 1 rows" in text
    assert "score_state=SCORED" in text and "tz_offset_missing=True" in text
    assert "cycle_date=null" in text and "max_hr_bpm=zero" in text and "avg_hr_bpm=above" in text
    assert "day_strain=ok" in text  # 0 is inside 0-21
    assert "$.<key>" in text and "$.score.average_heart_rate" in text
    assert MARKER not in text and "4242424" not in text
