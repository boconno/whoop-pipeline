-- One row per workout from the CSV export (workouts.csv), in the shared workout contract.
-- Times are local in the cycle's 'Cycle timezone' offset.

with source as (
    select * from {{ source('export', 'export_workouts') }}
),

parsed as (
    select
        {{ export_local_ts('"Cycle start time"') }} as cycle_start_at_local,
        {{ offset_minutes('"Cycle timezone"') }} as parsed_offset_minutes,
        {{ export_local_ts('"Workout start time"') }} as workout_start_at_local,
        {{ export_local_ts('"Workout end time"') }} as workout_end_at_local,
        {{ to_number('"Duration (min)"') }} as duration_min,
        {{ clean_text('"Activity name"') }} as activity_name,
        {{ to_number('"Activity Strain"') }} as activity_strain,
        -- ASSUMED kilocalories despite the 'cal' header (unverified; see YAML).
        {{ to_number('"Energy burned (cal)"') }} as energy_burned_kcal,
        {{ to_number('"Max HR (bpm)"') }} as max_hr_bpm,
        {{ to_number('"Average HR (bpm)"') }} as avg_hr_bpm,
        {{ to_number('"HR Zone 1 %"') }} as hr_zone_1_pct,
        {{ to_number('"HR Zone 2 %"') }} as hr_zone_2_pct,
        {{ to_number('"HR Zone 3 %"') }} as hr_zone_3_pct,
        {{ to_number('"HR Zone 4 %"') }} as hr_zone_4_pct,
        {{ to_number('"HR Zone 5 %"') }} as hr_zone_5_pct,
        {{ to_bool('"GPS enabled"') }} as gps_enabled
    from source
),

filled as (
    select
        *,
        {{ fill_missing_offset('parsed_offset_minutes', 'workout_start_at_local') }}
            as tz_offset_minutes,
        parsed_offset_minutes is null as tz_offset_is_inferred
    from parsed
)

select
    'export' as source,
    {{ local_to_utc('cycle_start_at_local', 'tz_offset_minutes') }} as cycle_start_at_utc,
    {{ local_to_utc('workout_start_at_local', 'tz_offset_minutes') }} as workout_start_at_utc,
    {{ local_to_utc('workout_end_at_local', 'tz_offset_minutes') }} as workout_end_at_utc,
    {{ format_offset('tz_offset_minutes') }} as tz_offset,
    tz_offset_minutes,
    tz_offset_is_inferred,
    workout_start_at_local,
    workout_end_at_local,
    cast(workout_start_at_local as date) as workout_date_local,
    duration_min,
    activity_name,
    activity_strain,
    energy_burned_kcal,
    max_hr_bpm,
    avg_hr_bpm,
    hr_zone_1_pct,
    hr_zone_2_pct,
    hr_zone_3_pct,
    hr_zone_4_pct,
    hr_zone_5_pct,
    gps_enabled
from filled
