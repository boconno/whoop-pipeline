"""Generate synthetic WHOOP data in the CSV export format.

Every value is made up by a seeded random number generator, so the output is the same
on every run. Metrics are lightly linked so charts look believable: more sleep and
a lower previous-day strain push HRV and recovery up.
"""

import csv
import random
from datetime import date, datetime, time, timedelta
from pathlib import Path

from whoop_pipeline.ingest.csv_export import EXPORT_FILES

START_DATE = date(2025, 10, 1)  # first wake-up date; fixed so the output never changes
TIMEZONE = "UTC-05:00"
ACTIVITIES = ["Running", "Cycling", "Weightlifting", "Walking", "Yoga", "Swimming"]
MAX_STRAIN = 21.0


def _clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def _ts(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%d %H:%M:%S")


def _zone_split(rng: random.Random) -> list[int]:
    """Five heart-rate zone percentages that add up to 100."""
    weights = [rng.uniform(0.5, 3) for _ in range(5)]
    shares = [round(100 * w / sum(weights)) for w in weights]
    shares[0] += 100 - sum(shares)  # absorb rounding
    return shares


def generate(out_dir: Path, days: int = 365, seed: int = 42) -> dict[str, int]:
    """Write the export CSVs to out_dir. Returns rows written per file."""
    rng = random.Random(seed)

    # Each cycle starts when you fall asleep and ends when you next fall asleep.
    sleep_onsets = [
        datetime.combine(START_DATE + timedelta(days=i - 1), time(22, 30))
        + timedelta(minutes=round(rng.gauss(0, 35)))
        for i in range(days)
    ]

    cycles, sleeps, workouts = [], [], []
    hrv_baseline = 62.0
    prev_strain = 10.0

    for i, onset in enumerate(sleep_onsets):
        cycle_end = _ts(sleep_onsets[i + 1]) if i + 1 < days else ""  # current cycle is open
        cycle_cols = [_ts(onset), cycle_end, TIMEZONE]

        # Sleep
        sleep_need = round(450 + 4 * (prev_strain - 10))
        asleep = round(_clamp(rng.gauss(425, 40), 270, 560))
        awake = round(_clamp(rng.gauss(35, 12), 8, 90))
        in_bed = asleep + awake
        deep = round(asleep * rng.uniform(0.17, 0.23))
        rem = round(asleep * rng.uniform(0.20, 0.26))
        light = asleep - deep - rem
        wake = onset + timedelta(minutes=in_bed)
        performance = round(_clamp(100 * asleep / sleep_need, 40, 100))
        sleep_cols = [
            _ts(onset),
            _ts(wake),
            performance,
            round(rng.gauss(14.6, 0.4), 1),  # respiratory rate
            asleep,
            in_bed,
            light,
            deep,
            rem,
            awake,
            sleep_need,
            max(0, sleep_need - asleep),  # sleep debt
            round(100 * asleep / in_bed),  # efficiency
            round(_clamp(rng.gauss(78, 8), 40, 98)),  # consistency
        ]

        # Recovery: HRV drifts slowly around a baseline, nudged by sleep and yesterday's strain.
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
            _clamp(55 + 1.3 * (hrv - 62) + 0.4 * (performance - 85) + rng.gauss(0, 8), 1, 99)
        )

        # Workouts: most days have one, a few have two.
        roll = rng.random()
        n_workouts = 2 if roll < 0.08 else 1 if roll < 0.6 else 0
        rest_factor = 1 - _clamp(rng.gauss(7, 1.5), 2, 12) / MAX_STRAIN  # strain from daily life
        max_hr = round(rng.gauss(125, 8))
        for _ in range(n_workouts):
            duration = round(_clamp(rng.gauss(50, 20), 15, 150))
            start = wake + timedelta(minutes=rng.randint(60, 660))
            strain = _clamp(5 + 0.08 * duration + recovery / 50 + rng.gauss(0, 1.5), 3, 19)
            avg_hr = round(110 + 3 * strain + rng.gauss(0, 4))
            workout_max_hr = avg_hr + rng.randint(15, 35)
            max_hr = max(max_hr, workout_max_hr)
            rest_factor *= 1 - strain / MAX_STRAIN
            workouts.append(
                cycle_cols
                + [
                    _ts(start),
                    _ts(start + timedelta(minutes=duration)),
                    duration,
                    rng.choice(ACTIVITIES),
                    round(strain, 1),
                    round(duration * rng.uniform(8, 12)),  # energy burned
                    workout_max_hr,
                    avg_hr,
                    *_zone_split(rng),
                    "true" if rng.random() < 0.5 else "false",
                ]
            )

        # Strain is on a 0-21 scale; workouts combine so the total can't pass 21.
        day_strain = MAX_STRAIN * (1 - rest_factor)
        cycles.append(
            cycle_cols
            + [
                recovery,
                round(resting_hr),
                round(hrv),
                round(rng.gauss(33.6, 0.3), 1),  # skin temp
                round(_clamp(rng.gauss(96.5, 1), 92, 100), 1),  # blood oxygen
                round(day_strain, 1),
                round(1900 + 70 * day_strain + rng.gauss(0, 100)),  # energy burned
                max_hr,
                round(65 + day_strain + rng.gauss(0, 2)),  # average HR
            ]
            + sleep_cols
        )
        sleeps.append(cycle_cols + sleep_cols + ["false"])
        prev_strain = day_strain

    rows_by_file = {
        "physiological_cycles.csv": cycles,
        "sleeps.csv": sleeps,
        "workouts.csv": workouts,
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    for file_name, rows in rows_by_file.items():
        with open(out_dir / file_name, "w", newline="") as f:
            writer = csv.writer(f, lineterminator="\n")
            writer.writerow(EXPORT_FILES[file_name])
            writer.writerows(rows)
    return {name: len(rows) for name, rows in rows_by_file.items()}
