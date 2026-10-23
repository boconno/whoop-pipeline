"""Streamlit dashboard. Run with: uv run streamlit run src/whoop_pipeline/app.py

Reads sample data by default; set WHOOP_SOURCE=real to view your own data.
"""

import altair as alt
import streamlit as st

from whoop_pipeline import config
from whoop_pipeline.db import connect

SERIES_COLOR = "#2a78d6"

st.set_page_config(page_title="WHOOP Pipeline", layout="wide")

source = config.current_source()
db_path = config.DB_PATHS[source]

st.title("WHOOP Pipeline")
if source == "sample":
    st.caption("Showing **synthetic sample data**, not a real person's health data.")
else:
    st.caption("Showing **your real data** from data/whoop.duckdb (local only).")

if not db_path.exists():
    st.error(f"No database at `{db_path.relative_to(config.PROJECT_ROOT)}` yet.")
    st.code(f"uv run whoop-pipeline load --source {source}", language="sh")
    st.stop()

with connect(db_path, read_only=True) as conn:
    # The recovery score belongs to the day you wake up on.
    df = conn.execute(
        """
        SELECT
            CAST("Wake onset" AS DATE)       AS day,
            "Recovery score %"               AS recovery,
            "Heart rate variability (ms)"    AS hrv,
            "Resting heart rate (bpm)"       AS resting_hr
        FROM raw.physiological_cycles
        WHERE "Recovery score %" IS NOT NULL
        ORDER BY day
        """
    ).df()

col1, col2, col3, col4 = st.columns(4)
col1.metric("Days", f"{len(df):,}")
col2.metric("Avg recovery", f"{df['recovery'].mean():.0f}%")
col3.metric("Avg HRV", f"{df['hrv'].mean():.0f} ms")
col4.metric("Avg resting HR", f"{df['resting_hr'].mean():.0f} bpm")

st.subheader("Recovery score over time")
chart = (
    alt.Chart(df)
    .mark_line(color=SERIES_COLOR, strokeWidth=2)
    .encode(
        x=alt.X("day:T", title=None),
        y=alt.Y("recovery:Q", title="Recovery %", scale=alt.Scale(domain=[0, 100])),
        tooltip=[
            alt.Tooltip("day:T", title="Date", format="%a %b %d, %Y"),
            alt.Tooltip("recovery:Q", title="Recovery %"),
            alt.Tooltip("hrv:Q", title="HRV (ms)"),
            alt.Tooltip("resting_hr:Q", title="Resting HR (bpm)"),
        ],
    )
    .interactive(bind_y=False)
)
st.altair_chart(chart, width="stretch")

with st.expander("Show data table"):
    st.dataframe(df, hide_index=True, width="stretch")
