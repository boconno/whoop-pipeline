-- One row per WHOOP cycle from the CSV export (physiological_cycles.csv), in the shared
-- cycle contract. The sleep columns of that file are not staged here: sleeps.csv holds the
-- same sleeps (plus naps) and is staged in stg_export__sleeps.
-- Assumes export times are local wall-clock time in the 'Cycle timezone' offset; the
-- assert_export_timestamps_look_local test checks this on real data.
-- A missing or unrecognised 'Cycle timezone' is filled from the nearest cycle
-- (tz_offset_is_inferred = true) so the cycle still gets UTC times and a key.

with source as (
    select * from {{ source('export', 'export_physiological_cycles') }}
),

parsed as (
    select
        {{ export_local_ts('"Cycle start time"') }} as cycle_start_at_local,
        {{ export_local_ts('"Cycle end time"') }} as cycle_end_at_local,
        {{ offset_minutes('"Cycle timezone"') }} as parsed_offset_minutes,
        {{ to_number('"Recovery score %"') }} as recovery_score_pct,
        {{ to_number('"Resting heart rate (bpm)"') }} as resting_hr_bpm,
        {{ to_number('"Heart rate variability (ms)"') }} as hrv_ms,
        {{ to_number('"Skin temp (celsius)"') }} as skin_temp_c,
        {{ to_number('"Blood oxygen %"') }} as blood_oxygen_pct,
        {{ to_number('"Day Strain"') }} as day_strain,
        -- ASSUMED kilocalories despite the 'cal' header (unverified; see YAML).
        {{ to_number('"Energy burned (cal)"') }} as energy_burned_kcal,
        {{ to_number('"Max HR (bpm)"') }} as max_hr_bpm,
        {{ to_number('"Average HR (bpm)"') }} as avg_hr_bpm
    from source
),

filled as (
    select
        *,
        {{ fill_missing_offset('parsed_offset_minutes', 'cycle_start_at_local') }}
            as tz_offset_minutes,
        parsed_offset_minutes is null as tz_offset_is_inferred
    from parsed
)

select
    'export' as source,
    {{ local_to_utc('cycle_start_at_local', 'tz_offset_minutes') }} as cycle_start_at_utc,
    {{ local_to_utc('cycle_end_at_local', 'tz_offset_minutes') }} as cycle_end_at_utc,
    {{ format_offset('tz_offset_minutes') }} as tz_offset,
    tz_offset_minutes,
    tz_offset_is_inferred,
    cycle_start_at_local,
    cycle_end_at_local,
    cast(cycle_start_at_local as date) as cycle_start_date_local,
    recovery_score_pct,
    resting_hr_bpm,
    hrv_ms,
    skin_temp_c,
    blood_oxygen_pct,
    day_strain,
    energy_burned_kcal,
    max_hr_bpm,
    avg_hr_bpm
from filled
