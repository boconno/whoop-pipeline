"""The daily job: fetch -> load -> dbt, every morning.

The schedule starts switched off; turn it on under Automation in the UI. It only runs
while `whoop-pipeline ui` is running, and on the source that was chosen when it started.

A failed step is retried once, RETRY_DELAY_S later, unless a retry can't help: failed
dbt checks and problems you need to fix (see `safe_errors` in assets.py).
"""

from dagster import (
    AssetSelection,
    DefaultScheduleStatus,
    RetryPolicy,
    ScheduleDefinition,
    define_asset_job,
)

DAILY_CRON = "0 9 * * *"  # 09:00: after the morning's recovery is usually scored
# Stated, not taken from the computer, so the run time never shifts with the machine's
# setting. It only decides when the job runs: timestamps in the data are stored in UTC
# with their original offset either way.
TIMEZONE = "America/New_York"
RETRY_DELAY_S = 600

daily_job = define_asset_job(
    "whoop_daily",
    selection=AssetSelection.all(),
    description="Fetch new WHOOP records, reload the raw tables and run dbt build.",
    op_retry_policy=RetryPolicy(max_retries=1, delay=RETRY_DELAY_S),
)

daily_schedule = ScheduleDefinition(
    job=daily_job,
    cron_schedule=DAILY_CRON,
    execution_timezone=TIMEZONE,
    default_status=DefaultScheduleStatus.STOPPED,
)
