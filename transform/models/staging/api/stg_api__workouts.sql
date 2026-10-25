-- PLACEHOLDER: built against a synthetic JSON fixture, not real WHOOP v2 responses.
-- Field names and units (e.g. kilojoule, zone *_milli) must be verified in Phase 4.
--
-- One row per workout from the API, in the shared workout contract. The fixture's
-- workouts carry no cycle_id, so each is assigned to the cycle whose time span contains
-- its start. HR zone percentages are each zone's share of zones 0-5 combined.

with workouts as (
    select * from {{ source('api', 'api_workouts') }}
    qualify row_number() over (partition by {{ json_text('$.id') }} order by fetched_at desc) = 1
),

cycles as (
    select
        {{ api_utc_ts(json_text('$.start')) }} as cycle_start_at_utc,
        {{ api_utc_ts(json_text('$.end')) }} as cycle_end_at_utc
    from {{ source('api', 'api_cycles') }}
    qualify row_number() over (partition by {{ json_text('$.id') }} order by fetched_at desc) = 1
),

parsed as (
    select
        {{ api_utc_ts(json_text('$.start')) }} as workout_start_at_utc,
        {{ api_utc_ts(json_text('$.end')) }} as workout_end_at_utc,
        {{ offset_minutes(json_text('$.timezone_offset')) }} as tz_offset_minutes,
        {{ clean_text(json_text('$.sport_name')) }} as activity_name,
        {{ to_number(json_text('$.score.strain')) }} as activity_strain,
        {{ to_number(json_text('$.score.kilojoule')) }} / 4.184 as energy_burned_kcal,
        {{ to_number(json_text('$.score.max_heart_rate')) }} as max_hr_bpm,
        {{ to_number(json_text('$.score.average_heart_rate')) }} as avg_hr_bpm,
        {{ to_number(json_text('$.score.distance_meter')) }} as distance_m,
        {{ to_number(json_text('$.score.zone_durations.zone_zero_milli')) }} as zone_0_ms,
        {{ to_number(json_text('$.score.zone_durations.zone_one_milli')) }} as zone_1_ms,
        {{ to_number(json_text('$.score.zone_durations.zone_two_milli')) }} as zone_2_ms,
        {{ to_number(json_text('$.score.zone_durations.zone_three_milli')) }} as zone_3_ms,
        {{ to_number(json_text('$.score.zone_durations.zone_four_milli')) }} as zone_4_ms,
        {{ to_number(json_text('$.score.zone_durations.zone_five_milli')) }} as zone_5_ms
    from workouts
),

with_totals as (
    select
        *,
        nullif(zone_0_ms + zone_1_ms + zone_2_ms + zone_3_ms + zone_4_ms + zone_5_ms, 0)
            as zone_total_ms
    from parsed
)

select
    'api' as source,
    c.cycle_start_at_utc,
    w.workout_start_at_utc,
    w.workout_end_at_utc,
    {{ format_offset('w.tz_offset_minutes') }} as tz_offset,
    w.tz_offset_minutes,
    false as tz_offset_is_inferred,
    {{ utc_to_local('w.workout_start_at_utc', 'w.tz_offset_minutes') }} as workout_start_at_local,
    {{ utc_to_local('w.workout_end_at_utc', 'w.tz_offset_minutes') }} as workout_end_at_local,
    cast({{ utc_to_local('w.workout_start_at_utc', 'w.tz_offset_minutes') }} as date)
        as workout_date_local,
    date_diff('minute', w.workout_start_at_utc, w.workout_end_at_utc) as duration_min,
    w.activity_name,
    w.activity_strain,
    w.energy_burned_kcal,
    w.max_hr_bpm,
    w.avg_hr_bpm,
    100 * w.zone_1_ms / w.zone_total_ms as hr_zone_1_pct,
    100 * w.zone_2_ms / w.zone_total_ms as hr_zone_2_pct,
    100 * w.zone_3_ms / w.zone_total_ms as hr_zone_3_pct,
    100 * w.zone_4_ms / w.zone_total_ms as hr_zone_4_pct,
    100 * w.zone_5_ms / w.zone_total_ms as hr_zone_5_pct,
    -- The API has no GPS flag; a recorded distance is the closest signal.
    w.distance_m is not null as gps_enabled
from with_totals as w
left join cycles as c
    on w.workout_start_at_utc >= c.cycle_start_at_utc
    and (c.cycle_end_at_utc is null or w.workout_start_at_utc < c.cycle_end_at_utc)
