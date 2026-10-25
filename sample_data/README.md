# Sample data: 100% synthetic

Nothing in this folder is real health data. Every file is written by a seeded generator
(`src/whoop_pipeline/synthetic/generate.py`), and a test checks the committed files match
its output byte for byte. To regenerate:

```sh
uv run whoop-pipeline generate-sample
```

- `*.csv`: one year of fake data in the WHOOP CSV export format, with deliberate edge cases:
  an in-progress latest cycle (blank end time and scores), naps, blank skin temp and blood
  oxygen on the oldest rows, days with two workouts, and a timezone change.
- `api/<kind>/<time>-full.json`: fake saved WHOOP v2 API responses, in the same folder
  layout `whoop-pipeline fetch` uses for real data, covering the most recent 14 cycles so
  the two sources overlap. Field names and types match real responses (a test checks this
  against the field list from `probe-api`). Includes the no-data day: SCORED with zero
  heart rates and a timezone value that isn't an offset.
