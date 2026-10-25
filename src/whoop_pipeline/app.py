"""Streamlit dashboard. Run with: uv run streamlit run src/whoop_pipeline/app.py

Reads the dbt marts. Sample data by default; set WHOOP_SOURCE=real to view your own
data, or WHOOP_DUCKDB_PATH to point at any database (e.g. the throwaway sample one).
"""

import os
from pathlib import Path

import altair as alt
import duckdb
import streamlit as st

from whoop_pipeline import config
from whoop_pipeline.db import connect

SERIES_COLOR = "#2a78d6"

st.set_page_config(page_title="WHOOP Pipeline", layout="wide")

source = config.current_source()
db_path = Path(os.environ.get(config.DB_PATH_ENV) or config.DB_PATHS[source])
setup_commands = (
    f"uv run whoop-pipeline load --source {source}\n"
    f"uv run whoop-pipeline dbt --source {source} build"
)

st.title("WHOOP Pipeline")
if source == "sample":
    st.caption("Showing **synthetic sample data**, not a real person's health data.")
else:
    st.caption("Showing **your real data** (local only).")

if not db_path.exists():
    st.error("No database yet. Build it with:")
    st.code(setup_commands, language="sh")
    st.stop()

try:
    with connect(db_path, read_only=True) as conn:
        # cycle_date is the day you woke up on, which is the day a recovery belongs to.
        df = conn.execute(
            """
            SELECT
                cycle_date         AS day,
                recovery_score_pct AS recovery,
                hrv_ms             AS hrv,
                resting_hr_bpm     AS resting_hr
            FROM marts.fct_cycles
            WHERE recovery_score_pct IS NOT NULL
            ORDER BY day
            """
        ).df()
except duckdb.CatalogException:
    st.error("The marts haven't been built yet. Build them with:")
    st.code(setup_commands, language="sh")
    st.stop()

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
