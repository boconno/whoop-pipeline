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
- `api_placeholder/<kind>/<time>-full.json`: a **PLACEHOLDER** guess at saved WHOOP v2
  API responses, in the same folder layout `whoop-pipeline fetch` uses for real data,
  covering the most recent 14 cycles so the two sources overlap. The field names and units
  are unverified and will be checked against real responses in Phase 4.
