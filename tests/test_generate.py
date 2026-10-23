import csv

from whoop_pipeline import config
from whoop_pipeline.ingest.csv_export import EXPORT_FILES
from whoop_pipeline.synthetic.generate import generate


def _read(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def test_writes_every_export_file_with_expected_headers(tmp_path):
    generate(tmp_path, days=30)
    for file_name, columns in EXPORT_FILES.items():
        with open(tmp_path / file_name, newline="") as f:
            assert next(csv.reader(f)) == columns


def test_one_cycle_and_one_sleep_per_day(tmp_path):
    counts = generate(tmp_path, days=30)
    assert counts["physiological_cycles.csv"] == 30
    assert counts["sleeps.csv"] == 30


def test_values_stay_in_realistic_ranges(tmp_path):
    generate(tmp_path, days=365)
    for row in _read(tmp_path / "physiological_cycles.csv"):
        assert 1 <= int(row["Recovery score %"]) <= 99
        assert 0 <= float(row["Day Strain"]) <= 21
        assert 20 <= int(row["Heart rate variability (ms)"]) <= 140
    for row in _read(tmp_path / "workouts.csv"):
        zones = [int(row[f"HR Zone {n} %"]) for n in range(1, 6)]
        assert sum(zones) == 100


def test_same_seed_gives_same_output(tmp_path):
    generate(tmp_path / "a", days=30, seed=7)
    generate(tmp_path / "b", days=30, seed=7)
    for file_name in EXPORT_FILES:
        assert (tmp_path / "a" / file_name).read_bytes() == (
            tmp_path / "b" / file_name
        ).read_bytes()


def test_committed_sample_data_matches_generator(tmp_path):
    """sample_data/ must be exactly what the generator produces, i.e. fully synthetic."""
    generate(tmp_path)
    for file_name in EXPORT_FILES:
        committed = (config.SAMPLE_DATA_DIR / file_name).read_bytes()
        assert committed == (tmp_path / file_name).read_bytes(), (
            f"sample_data/{file_name} differs from the generator; "
            "run `uv run whoop-pipeline generate-sample`"
        )
