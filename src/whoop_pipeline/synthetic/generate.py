"""Generate synthetic WHOOP data: CSV export files plus saved API responses.

Every value is made up by a seeded random number generator, so the output is the same
on every run. Metrics are lightly linked so charts look believable: less sleep and
a higher previous-day strain push HRV and recovery down.

Deliberate edge cases (the dbt models and tests must handle these):
- the latest cycle is in progress: blank end time and blank scores, no sleep yet
- occasional naps (sleeps.csv rows with Nap = true), including one in the API window
- skin temp and blood oxygen are blank on the oldest rows (older device)
- some days have two workouts
- a trip changes the timezone from UTC-05:00 to UTC-08:00 and back
- one completed cycle with no data at all (strap not worn): blank scores, no sleep or
  workouts, and an unrecognisable timezone value, as seen in real data. In the API it
  is SCORED with zero heart rates, also as seen in real data

Times in the CSVs are local wall-clock time with the offset in 'Cycle timezone'.
The saved API responses (api/) cover the most recent cycles of the same simulated days,
so the two sources overlap. Their field names and types match real WHOOP v2 responses.
"""

import csv
import json
import random
import uuid
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

from whoop_pipeline.ingest.api_json import API_FILES, saved_file_name
from whoop_pipeline.ingest.csv_export import EXPORT_FILES

START_DATE = date(2025, 10, 1)  # first wake-up date; fixed so the output never changes
HOME_OFFSET_MIN = -5 * 60  # UTC-05:00
TRIP_OFFSET_MIN = -8 * 60  # UTC-08:00
TRIP_CYCLES = range(200, 210)
NO_SKIN_TEMP_SPO2_CYCLES = 45  # oldest cycles have blank skin temp and blood oxygen
NAP_PROBABILITY = 0.05
NO_DATA_CYCLES_FROM_END = 6  # strap not worn: nothing recorded (inside the API window)
NO_DATA_TIMEZONE = "None"  # stand-in for a non-offset timezone value; the real one is unknown
API_OVERLAP_CYCLES = 14  # the API fixture covers the most recent cycles only
ACTIVITIES = ["Running", "Cycling", "Weightlifting", "Walking", "Yoga", "Swimming"]
MAX_STRAIN = 21.0
KJ_PER_KCAL = 4.184
FAKE_USER_ID = 10001
API_DIR_NAME = "api"
API_NOTE = (
    "SYNTHETIC. Not real data. Field names and types match real WHOOP v2 responses "
    "(checked with `whoop-pipeline probe-api` in Phase 4c); the values are made up."
)
SPORT_IDS = {name: 100 + i for i, name in enumerate(ACTIVITIES)}  # made-up ids


def _clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def _blank(value) -> str:
    return "" if value is None else value


def _export_ts(utc: datetime, offset_min: int) -> str:
    return (utc + timedelta(minutes=offset_min)).strftime("%Y-%m-%d %H:%M:%S")


def _export_tz(offset_min: int) -> str:
    sign = "-" if offset_min < 0 else "+"
    return f"UTC{sign}{abs(offset_min) // 60:02d}:{abs(offset_min) % 60:02d}"


def _api_ts(utc: datetime | None) -> str | None:
    return None if utc is None else utc.strftime("%Y-%m-%dT%H:%M:%S.000Z")


def _api_tz(offset_min: int) -> str:
    return _export_tz(offset_min).removeprefix("UTC")


def _zone_split(rng: random.Random) -> list[int]:
    """Five heart-rate zone percentages that add up to 100."""
    weights = [rng.uniform(0.5, 3) for _ in range(5)]
    shares = [round(100 * w / sum(weights)) for w in weights]
    shares[0] += 100 - sum(shares)  # absorb rounding
    return shares


def _sleep(rng, start, asleep, awake, need_parts, is_nap):
    """Build one sleep (main or nap). need_parts is None for naps."""
    deep = round(asleep * rng.uniform(0.17, 0.23))
    rem = round(asleep * rng.uniform(0.20, 0.26))
    in_bed = asleep + awake
    need = sum(need_parts.values()) if need_parts else None
    return {
        "id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        "start": start,
        "end": start + timedelta(minutes=in_bed),
        "is_nap": is_nap,
        "asleep": asleep,
        "in_bed": in_bed,
        "light": asleep - deep - rem,
        "deep": deep,
        "rem": rem,
        "awake": awake,
        "need_parts": need_parts,
        "need": need,
        "performance": None if is_nap else round(_clamp(100 * asleep / need, 40, 100)),
        "respiratory_rate": round(rng.gauss(14.6, 0.4), 1),
        "efficiency": round(100 * asleep / in_bed),
        "consistency": None if is_nap else round(_clamp(rng.gauss(78, 8), 40, 98)),
    }


def simulate(days: int = 365, seed: int = 42) -> list[dict]:
    """Simulate `days` WHOOP cycles. All datetimes are naive UTC."""
    rng = random.Random(seed)

    offsets = [TRIP_OFFSET_MIN if i in TRIP_CYCLES else HOME_OFFSET_MIN for i in range(days)]
    # Each cycle starts when you fall asleep (about 22:30 local) and ends at the next one.
    starts = [
        datetime.combine(START_DATE + timedelta(days=i - 1), time(22, 30))
        + timedelta(minutes=round(rng.gauss(0, 35)) - offsets[i])
        for i in range(days)
    ]

    cycles = []
    hrv_baseline = 62.0
    prev_strain = 10.0
    prev_shortfall = 0
    for i, start in enumerate(starts):
        cycle = {
            "index": i,
            "id": 1_000_000 + i,
            "start": start,
            "end": starts[i + 1] if i + 1 < days else None,
            "offset": offsets[i],
            "no_data": i == days - NO_DATA_CYCLES_FROM_END,
            "sleep": None,
            "naps": [],
            "workouts": [],
        }
        cycles.append(cycle)
        # In progress (asleep right now) or no data recorded: nothing scored.
        if cycle["end"] is None or cycle["no_data"]:
            cycle["scores"] = None
            continue

        # Sleep: need grows with yesterday's strain and with leftover debt.
        need_parts = {
            "baseline": 450,
            "strain": round(4 * (prev_strain - 10)),
            "debt": round(0.3 * prev_shortfall),
            "nap": 0,
        }
        asleep = round(_clamp(rng.gauss(425, 40), 270, 560))
        awake = round(_clamp(rng.gauss(35, 12), 8, 90))
        sleep = _sleep(rng, start, asleep, awake, need_parts, is_nap=False)
        cycle["sleep"] = sleep
        prev_shortfall = max(0, sleep["need"] - asleep)

        # Recovery: HRV drifts around a baseline, pushed down by short sleep and high strain.
        hrv_baseline += 0.05 * (62 - hrv_baseline) + rng.gauss(0, 0.6)
        hrv = _clamp(
            hrv_baseline + 0.06 * (asleep - 425) - 1.2 * (prev_strain - 10) + rng.gauss(0, 6),
            20,
            140,
        )
        resting_hr = _clamp(
            54 - 0.12 * (hrv - 62) + 0.25 * (prev_strain - 10) + rng.gauss(0, 2), 40, 75
        )
        recovery = round(
            _clamp(
                55 + 1.3 * (hrv - 62) + 0.4 * (sleep["performance"] - 85) + rng.gauss(0, 8), 1, 99
            )
        )
        has_new_sensors = i >= NO_SKIN_TEMP_SPO2_CYCLES

        # Workouts: most days have one, a few have two.
        roll = rng.random()
        n_workouts = 2 if roll < 0.08 else 1 if roll < 0.6 else 0
        rest_factor = 1 - _clamp(rng.gauss(7, 1.5), 2, 12) / MAX_STRAIN  # strain from daily life
        max_hr = round(rng.gauss(125, 8))
        earliest = sleep["end"] + timedelta(minutes=60)  # workouts never overlap
        for _ in range(n_workouts):
            duration = round(_clamp(rng.gauss(50, 20), 15, 150))
            w_start = earliest + timedelta(minutes=rng.randint(0, 360))
            earliest = w_start + timedelta(minutes=duration + 30)
            strain = round(
                _clamp(5 + 0.08 * duration + recovery / 50 + rng.gauss(0, 1.5), 3, 19), 1
            )
            avg_hr = round(110 + 3 * strain + rng.gauss(0, 4))
            gps = rng.random() < 0.5
            workout = {
                "id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
                "start": w_start,
                "end": w_start + timedelta(minutes=duration),
                "duration": duration,
                "activity": rng.choice(ACTIVITIES),
                "strain": strain,
                "kcal": round(duration * rng.uniform(8, 12)),
                "max_hr": avg_hr + rng.randint(15, 35),
                "avg_hr": avg_hr,
                "zones": _zone_split(rng),
                "gps": gps,
                "distance_m": round(duration * rng.uniform(80, 200)) if gps else None,
            }
            cycle["workouts"].append(workout)
            max_hr = max(max_hr, workout["max_hr"])
            rest_factor *= 1 - strain / MAX_STRAIN

        # Naps happen in the afternoon, well before the next cycle starts. One is forced
        # into the API overlap window so both sources include a nap.
        if rng.random() < NAP_PROBABILITY or i == days - 3:
            nap_start = sleep["end"] + timedelta(minutes=rng.randint(420, 540))
            nap_asleep = rng.randint(20, 80)
            cycle["naps"].append(
                _sleep(rng, nap_start, nap_asleep, rng.randint(2, 10), None, is_nap=True)
            )

        # Strain is on a 0-21 scale; workouts combine so the total can't pass 21.
        day_strain = round(MAX_STRAIN * (1 - rest_factor), 1)
        cycle["scores"] = {
            "recovery": recovery,
            "resting_hr": round(resting_hr),
            "hrv": round(hrv, 1),
            "skin_temp": round(rng.gauss(33.6, 0.3), 1) if has_new_sensors else None,
            "spo2": round(_clamp(rng.gauss(96.5, 1), 92, 100), 1) if has_new_sensors else None,
            "strain": day_strain,
            "kcal": round(1900 + 70 * day_strain + rng.gauss(0, 100)),
            "max_hr": max_hr,
            "avg_hr": round(65 + day_strain + rng.gauss(0, 2)),
        }
        prev_strain = day_strain
    return cycles


# --- CSV export format -------------------------------------------------------------------


def _export_sleep_cols(s: dict, offset: int) -> list:
    return [
        _export_ts(s["start"], offset),
        _export_ts(s["end"], offset),
        _blank(s["performance"]),
        s["respiratory_rate"],
        s["asleep"],
        s["in_bed"],
        s["light"],
        s["deep"],
        s["rem"],
        s["awake"],
        _blank(s["need"]),
        _blank(s["need_parts"] and s["need_parts"]["debt"]),
        s["efficiency"],
        _blank(s["consistency"]),
    ]


def export_rows(cycles: list[dict]) -> dict[str, list[list]]:
    rows = {name: [] for name in EXPORT_FILES}
    for c in cycles:
        off = c["offset"]
        cycle_cols = [
            _export_ts(c["start"], off),
            _export_ts(c["end"], off) if c["end"] else "",
            NO_DATA_TIMEZONE if c["no_data"] else _export_tz(off),
        ]
        if c["scores"] is None:
            rows["physiological_cycles.csv"].append(cycle_cols + [""] * 23)
            continue
        sc = c["scores"]
        rows["physiological_cycles.csv"].append(
            cycle_cols
            + [
                sc["recovery"],
                sc["resting_hr"],
                round(sc["hrv"]),
                _blank(sc["skin_temp"]),
                _blank(sc["spo2"]),
                sc["strain"],
                sc["kcal"],
                sc["max_hr"],
                sc["avg_hr"],
            ]
            + _export_sleep_cols(c["sleep"], off)
        )
        for s in [c["sleep"], *c["naps"]]:
            rows["sleeps.csv"].append(
                cycle_cols + _export_sleep_cols(s, off) + ["true" if s["is_nap"] else "false"]
            )
        for w in c["workouts"]:
            rows["workouts.csv"].append(
                cycle_cols
                + [
                    _export_ts(w["start"], off),
                    _export_ts(w["end"], off),
                    w["duration"],
                    w["activity"],
                    w["strain"],
                    w["kcal"],
                    w["max_hr"],
                    w["avg_hr"],
                    *w["zones"],
                    "true" if w["gps"] else "false",
                ]
            )
    return rows


# --- API response format ------------------------------------------------------------------


def _api_common(c: dict, start, end, scored: bool) -> dict:
    return {
        "user_id": FAKE_USER_ID,
        "created_at": _api_ts(start),
        "updated_at": _api_ts(end or start),
        "start": _api_ts(start),
        "end": _api_ts(end),
        # The real no-data cycle has a non-offset text value here, as in the export.
        "timezone_offset": NO_DATA_TIMEZONE if c["no_data"] else _api_tz(c["offset"]),
        "score_state": "SCORED" if scored else "PENDING_SCORE",
    }


def _api_sleep(c: dict, s: dict) -> dict:
    minute = 60_000
    parts = s["need_parts"] or {"baseline": 0, "strain": 0, "debt": 0, "nap": 0}
    return {
        "id": s["id"],
        "cycle_id": c["id"],
        **_api_common(c, s["start"], s["end"], scored=True),
        "v1_id": None,
        "nap": s["is_nap"],
        "score": {
            "stage_summary": {
                "sleep_cycle_count": s["asleep"] // 90,
                "disturbance_count": s["awake"] // 4,
                "total_in_bed_time_milli": s["in_bed"] * minute,
                "total_awake_time_milli": s["awake"] * minute,
                "total_no_data_time_milli": 0,
                "total_light_sleep_time_milli": s["light"] * minute,
                "total_slow_wave_sleep_time_milli": s["deep"] * minute,
                "total_rem_sleep_time_milli": s["rem"] * minute,
            },
            "sleep_needed": {
                "baseline_milli": parts["baseline"] * minute,
                "need_from_sleep_debt_milli": parts["debt"] * minute,
                "need_from_recent_strain_milli": parts["strain"] * minute,
                "need_from_recent_nap_milli": parts["nap"] * minute,
            },
            "respiratory_rate": s["respiratory_rate"],
            "sleep_performance_percentage": s["performance"],
            "sleep_consistency_percentage": s["consistency"],
            "sleep_efficiency_percentage": s["efficiency"],
        },
    }


def api_records(cycles: list[dict]) -> dict[str, list[dict]]:
    records = {kind: [] for kind in API_FILES}
    for c in cycles[-API_OVERLAP_CYCLES:]:
        sc = c["scores"]
        if c["no_data"]:  # real data: SCORED, but with zero heart rates
            score = {"strain": 0.0, "kilojoule": 0.0, "average_heart_rate": 0, "max_heart_rate": 0}
        else:
            score = sc and {
                "strain": sc["strain"],
                "kilojoule": round(sc["kcal"] * KJ_PER_KCAL, 1),
                "average_heart_rate": sc["avg_hr"],
                "max_heart_rate": sc["max_hr"],
            }
        records["cycles"].append(
            {
                "id": c["id"],
                **_api_common(c, c["start"], c["end"], scored=score is not None),
                "score": score,
                "step_count": round(4000 + 450 * sc["strain"]) if sc else None,
            }
        )
        if sc is None:
            continue
        records["recoveries"].append(
            {
                "cycle_id": c["id"],
                "sleep_id": c["sleep"]["id"],
                "user_id": FAKE_USER_ID,
                "created_at": _api_ts(c["sleep"]["end"]),
                "updated_at": _api_ts(c["sleep"]["end"]),
                "score_state": "SCORED",
                "score": {
                    "user_calibrating": False,
                    "recovery_score": sc["recovery"],
                    "resting_heart_rate": sc["resting_hr"],
                    "hrv_rmssd_milli": sc["hrv"],
                    "spo2_percentage": sc["spo2"],
                    "skin_temp_celsius": sc["skin_temp"],
                },
            }
        )
        for s in [c["sleep"], *c["naps"]]:
            records["sleeps"].append(_api_sleep(c, s))
        for w in c["workouts"]:
            zone_ms = [round(w["duration"] * 60_000 * share / 100) for share in w["zones"]]
            records["workouts"].append(
                {
                    "id": w["id"],
                    **_api_common(c, w["start"], w["end"], scored=True),
                    "v1_id": None,
                    "sport_id": SPORT_IDS[w["activity"]],
                    "sport_name": w["activity"].lower(),
                    "score": {
                        "strain": w["strain"],
                        "average_heart_rate": w["avg_hr"],
                        "max_heart_rate": w["max_hr"],
                        "kilojoule": round(w["kcal"] * KJ_PER_KCAL, 1),
                        "percent_recorded": 100,
                        "distance_meter": w["distance_m"],
                        "altitude_gain_meter": w["distance_m"] and round(w["distance_m"] / 400, 1),
                        "altitude_change_meter": w["distance_m"] and 0.0,
                        "zone_durations": {
                            "zone_zero_milli": 0,
                            "zone_one_milli": zone_ms[0],
                            "zone_two_milli": zone_ms[1],
                            "zone_three_milli": zone_ms[2],
                            "zone_four_milli": zone_ms[3],
                            "zone_five_milli": zone_ms[4],
                        },
                    },
                }
            )
    return records


def generate(out_dir: Path, days: int = 365, seed: int = 42) -> dict[str, int]:
    """Write the export CSVs and API fixture under out_dir. Returns records per file."""
    cycles = simulate(days, seed)
    counts = {}

    out_dir.mkdir(parents=True, exist_ok=True)
    for file_name, rows in export_rows(cycles).items():
        with open(out_dir / file_name, "w", newline="") as f:
            writer = csv.writer(f, lineterminator="\n")
            writer.writerow(EXPORT_FILES[file_name])
            writer.writerows(rows)
        counts[file_name] = len(rows)

    # One full fetch per kind, saved the way `whoop-pipeline fetch` saves real data.
    fetched_at = (cycles[-1]["start"] + timedelta(hours=10)).replace(tzinfo=UTC)
    for kind, recs in api_records(cycles).items():
        kind_dir = out_dir / API_DIR_NAME / kind
        kind_dir.mkdir(parents=True, exist_ok=True)
        for old in kind_dir.glob("*.json"):  # from an earlier run with other settings
            old.unlink()
        doc = {
            "_note": API_NOTE,
            "endpoint": API_FILES[kind].endpoint,
            "fetched_at": _api_ts(fetched_at),
            "records": recs,
        }
        file_name = saved_file_name(fetched_at, full=True)
        (kind_dir / file_name).write_text(json.dumps(doc, indent=2) + "\n")
        counts[f"{API_DIR_NAME}/{kind}/{file_name}"] = len(recs)
    return counts
