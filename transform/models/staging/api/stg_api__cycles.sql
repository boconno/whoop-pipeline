-- One row per WHOOP cycle from the API, in the shared cycle contract. The API returns
-- recovery as a separate record, so it is joined on here (the export puts it on the
-- cycle row). If a record was fetched more than once, the latest fetch wins.
--
-- A day without strap data comes back SCORED but with zero heart rates and a
-- timezone_offset that isn't an offset (seen in real data). Its scores become NULL,
-- like the export's blanks, and its offset is taken from the neighbouring cycles.

with cycles as (
    select * from {{ source('api', 'api_cycles') }}
    qualify row_number() over (partition by {{ json_text('$.id') }} order by fetched_at desc) = 1
),

recoveries as (
    select * from {{ source('api', 'api_recoveries') }}
    qualify row_number() over (
        partition by {{ json_text('$.cycle_id') }} order by fetched_at desc
    ) = 1
),

parsed_cycles as (
    select
        {{ json_text('$.id') }} as cycle_id,
        {{ api_utc_ts(json_text('$.start')) }} as cycle_start_at_utc,
        {{ api_utc_ts(json_text('$.end')) }} as cycle_end_at_utc,
        {{ offset_minutes(json_text('$.timezone_offset')) }} as parsed_offset_minutes,
        coalesce({{ to_number(json_text('$.score.max_heart_rate')) }} > 0, false) as has_data,
        {{ to_number(json_text('$.score.strain')) }} as day_strain,
        {{ to_number(json_text('$.score.kilojoule')) }} / 4.184 as energy_burned_kcal,
        {{ to_number(json_text('$.score.max_heart_rate')) }} as max_hr_bpm,
        {{ to_number(json_text('$.score.average_heart_rate')) }} as avg_hr_bpm
    from cycles
),

filled_cycles as (
    select
        *,
        {{ fill_missing_offset('parsed_offset_minutes', 'cycle_start_at_utc') }}
            as tz_offset_minutes,
        parsed_offset_minutes is null as tz_offset_is_inferred
    from parsed_cycles
),

parsed_recoveries as (
    select
        {{ json_text('$.cycle_id') }} as cycle_id,
        {{ to_number(json_text('$.score.recovery_score')) }} as recovery_score_pct,
        {{ to_number(json_text('$.score.resting_heart_rate')) }} as resting_hr_bpm,
        -- hrv_rmssd_milli is HRV in milliseconds, the same unit as the export.
        {{ to_number(json_text('$.score.hrv_rmssd_milli')) }} as hrv_ms,
        {{ to_number(json_text('$.score.skin_temp_celsius')) }} as skin_temp_c,
        {{ to_number(json_text('$.score.spo2_percentage')) }} as blood_oxygen_pct
    from recoveries
)

select
    'api' as source,
    c.cycle_start_at_utc,
    c.cycle_end_at_utc,
    {{ format_offset('c.tz_offset_minutes') }} as tz_offset,
    c.tz_offset_minutes,
    c.tz_offset_is_inferred,
    {{ utc_to_local('c.cycle_start_at_utc', 'c.tz_offset_minutes') }} as cycle_start_at_local,
    {{ utc_to_local('c.cycle_end_at_utc', 'c.tz_offset_minutes') }} as cycle_end_at_local,
    cast({{ utc_to_local('c.cycle_start_at_utc', 'c.tz_offset_minutes') }} as date)
        as cycle_start_date_local,
    r.recovery_score_pct,
    r.resting_hr_bpm,
    r.hrv_ms,
    r.skin_temp_c,
    r.blood_oxygen_pct,
    case when c.has_data then c.day_strain end as day_strain,
    case when c.has_data then c.energy_burned_kcal end as energy_burned_kcal,
    case when c.has_data then c.max_hr_bpm end as max_hr_bpm,
    case when c.has_data then c.avg_hr_bpm end as avg_hr_bpm
from filled_cycles as c
left join parsed_recoveries as r using (cycle_id)
