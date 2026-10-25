-- PLACEHOLDER: built against a synthetic JSON fixture, not real WHOOP v2 responses.
-- Field names and units (e.g. *_milli durations) must be verified in Phase 4.
--
-- One row per sleep (main sleeps and naps) from the API, in the shared sleep contract.
-- Durations arrive in milliseconds and are converted to minutes. The cycle is found
-- through cycle_id.

with sleeps as (
    select * from {{ source('api', 'api_sleeps') }}
    qualify row_number() over (partition by {{ json_text('$.id') }} order by fetched_at desc) = 1
),

cycles as (
    select
        {{ json_text('$.id') }} as cycle_id,
        {{ api_utc_ts(json_text('$.start')) }} as cycle_start_at_utc
    from {{ source('api', 'api_cycles') }}
    qualify row_number() over (partition by {{ json_text('$.id') }} order by fetched_at desc) = 1
),

parsed as (
    select
        {{ json_text('$.cycle_id') }} as cycle_id,
        {{ api_utc_ts(json_text('$.start')) }} as sleep_start_at_utc,
        {{ api_utc_ts(json_text('$.end')) }} as sleep_end_at_utc,
        {{ offset_minutes(json_text('$.timezone_offset')) }} as tz_offset_minutes,
        {{ to_bool(json_text('$.nap')) }} as is_nap,
        {{ to_number(json_text('$.score.sleep_performance_percentage')) }} as sleep_performance_pct,
        {{ to_number(json_text('$.score.respiratory_rate')) }} as respiratory_rate_rpm,
        {{ to_number(json_text('$.score.stage_summary.total_in_bed_time_milli')) }} / 60000
            as in_bed_min,
        {{ to_number(json_text('$.score.stage_summary.total_light_sleep_time_milli')) }} / 60000
            as light_sleep_min,
        {{ to_number(json_text('$.score.stage_summary.total_slow_wave_sleep_time_milli')) }}
            / 60000 as deep_sleep_min,
        {{ to_number(json_text('$.score.stage_summary.total_rem_sleep_time_milli')) }} / 60000
            as rem_sleep_min,
        {{ to_number(json_text('$.score.stage_summary.total_awake_time_milli')) }} / 60000
            as awake_min,
        -- Total need = baseline + debt + recent strain + recent nap (nap is usually negative).
        (
            {{ to_number(json_text('$.score.sleep_needed.baseline_milli')) }}
            + {{ to_number(json_text('$.score.sleep_needed.need_from_sleep_debt_milli')) }}
            + {{ to_number(json_text('$.score.sleep_needed.need_from_recent_strain_milli')) }}
            + {{ to_number(json_text('$.score.sleep_needed.need_from_recent_nap_milli')) }}
        ) / 60000 as sleep_need_min,
        {{ to_number(json_text('$.score.sleep_needed.need_from_sleep_debt_milli')) }} / 60000
            as sleep_debt_min,
        {{ to_number(json_text('$.score.sleep_efficiency_percentage')) }} as sleep_efficiency_pct,
        {{ to_number(json_text('$.score.sleep_consistency_percentage')) }} as sleep_consistency_pct
    from sleeps
)

select
    'api' as source,
    p.sleep_start_at_utc,
    p.sleep_end_at_utc,
    c.cycle_start_at_utc,
    {{ format_offset('p.tz_offset_minutes') }} as tz_offset,
    p.tz_offset_minutes,
    false as tz_offset_is_inferred,
    {{ utc_to_local('p.sleep_start_at_utc', 'p.tz_offset_minutes') }} as sleep_start_at_local,
    {{ utc_to_local('p.sleep_end_at_utc', 'p.tz_offset_minutes') }} as sleep_end_at_local,
    cast({{ utc_to_local('p.sleep_end_at_utc', 'p.tz_offset_minutes') }} as date)
        as sleep_date_local,
    p.is_nap,
    p.sleep_performance_pct,
    p.respiratory_rate_rpm,
    p.light_sleep_min + p.deep_sleep_min + p.rem_sleep_min as asleep_min,
    p.in_bed_min,
    p.light_sleep_min,
    p.deep_sleep_min,
    p.rem_sleep_min,
    p.awake_min,
    -- The export leaves need, debt, performance and consistency blank for naps; match it.
    case when not p.is_nap then p.sleep_need_min end as sleep_need_min,
    case when not p.is_nap then p.sleep_debt_min end as sleep_debt_min,
    p.sleep_efficiency_pct,
    p.sleep_consistency_pct
from parsed as p
left join cycles as c using (cycle_id)
