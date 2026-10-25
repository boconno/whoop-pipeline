-- One row per sleep (main sleeps and naps) from the CSV export (sleeps.csv), in the
-- shared sleep contract. Times are local in the cycle's 'Cycle timezone' offset.

with source as (
    select * from {{ source('export', 'export_sleeps') }}
),

parsed as (
    select
        {{ export_local_ts('"Cycle start time"') }} as cycle_start_at_local,
        {{ offset_minutes('"Cycle timezone"') }} as parsed_offset_minutes,
        {{ export_local_ts('"Sleep onset"') }} as sleep_start_at_local,
        {{ export_local_ts('"Wake onset"') }} as sleep_end_at_local,
        {{ to_bool('"Nap"') }} as is_nap,
        {{ to_number('"Sleep performance %"') }} as sleep_performance_pct,
        {{ to_number('"Respiratory rate (rpm)"') }} as respiratory_rate_rpm,
        {{ to_number('"Asleep duration (min)"') }} as asleep_min,
        {{ to_number('"In bed duration (min)"') }} as in_bed_min,
        {{ to_number('"Light sleep duration (min)"') }} as light_sleep_min,
        {{ to_number('"Deep (SWS) duration (min)"') }} as deep_sleep_min,
        {{ to_number('"REM duration (min)"') }} as rem_sleep_min,
        {{ to_number('"Awake duration (min)"') }} as awake_min,
        {{ to_number('"Sleep need (min)"') }} as sleep_need_min,
        {{ to_number('"Sleep debt (min)"') }} as sleep_debt_min,
        {{ to_number('"Sleep efficiency %"') }} as sleep_efficiency_pct,
        {{ to_number('"Sleep consistency %"') }} as sleep_consistency_pct
    from source
),

filled as (
    select
        *,
        {{ fill_missing_offset('parsed_offset_minutes', 'sleep_start_at_local') }}
            as tz_offset_minutes,
        parsed_offset_minutes is null as tz_offset_is_inferred
    from parsed
)

select
    'export' as source,
    {{ local_to_utc('sleep_start_at_local', 'tz_offset_minutes') }} as sleep_start_at_utc,
    {{ local_to_utc('sleep_end_at_local', 'tz_offset_minutes') }} as sleep_end_at_utc,
    {{ local_to_utc('cycle_start_at_local', 'tz_offset_minutes') }} as cycle_start_at_utc,
    {{ format_offset('tz_offset_minutes') }} as tz_offset,
    tz_offset_minutes,
    tz_offset_is_inferred,
    sleep_start_at_local,
    sleep_end_at_local,
    cast(sleep_end_at_local as date) as sleep_date_local,
    is_nap,
    sleep_performance_pct,
    respiratory_rate_rpm,
    asleep_min,
    in_bed_min,
    light_sleep_min,
    deep_sleep_min,
    rem_sleep_min,
    awake_min,
    sleep_need_min,
    sleep_debt_min,
    sleep_efficiency_pct,
    sleep_consistency_pct
from filled
