-- One row per WHOOP cycle: recovery, the cycle's main sleep, strain, naps and workouts.
--
-- cycle_date is the local calendar date the cycle "belongs to": the day you woke up from
-- its main sleep (how the WHOOP app labels days). For a cycle with no main sleep yet
-- (in progress), it falls back to the local date 12 hours after the cycle started.

with cycles as (
    select * from {{ ref('int_cycles') }}
),

sleeps as (
    select * from {{ ref('int_sleeps') }}
),

workouts as (
    select * from {{ ref('int_workouts') }}
),

main_sleep as (
    select *
    from sleeps
    where not coalesce(is_nap, false)
    qualify row_number() over (
        partition by cycle_start_at_utc
        order by in_bed_min desc nulls last, sleep_start_at_utc
    ) = 1
),

naps as (
    select
        cycle_start_at_utc,
        count(*) as nap_count,
        sum(asleep_min) as nap_asleep_min
    from sleeps
    where is_nap
    group by cycle_start_at_utc
),

workout_totals as (
    select
        cycle_start_at_utc,
        count(*) as workout_count,
        sum(duration_min) as workout_duration_min
    from workouts
    group by cycle_start_at_utc
)

select
    c.cycle_start_at_utc,
    coalesce(
        s.sleep_date_local,
        cast(c.cycle_start_at_local + interval 12 hour as date)
    ) as cycle_date,
    c.cycle_end_at_utc,
    c.cycle_end_at_utc is null as is_in_progress,
    c.source,
    c.tz_offset,
    c.tz_offset_minutes,
    c.tz_offset_is_inferred,
    c.cycle_start_at_local,
    c.cycle_end_at_local,

    -- recovery
    c.recovery_score_pct,
    c.resting_hr_bpm,
    c.hrv_ms,
    c.skin_temp_c,
    c.blood_oxygen_pct,

    -- strain
    c.day_strain,
    c.energy_burned_kcal,
    c.max_hr_bpm,
    c.avg_hr_bpm,

    -- main sleep
    s.sleep_start_at_utc,
    s.sleep_start_at_local,
    s.sleep_end_at_local,
    s.sleep_performance_pct,
    s.respiratory_rate_rpm,
    s.asleep_min,
    s.in_bed_min,
    s.light_sleep_min,
    s.deep_sleep_min,
    s.rem_sleep_min,
    s.awake_min,
    s.sleep_need_min,
    s.sleep_debt_min,
    s.sleep_efficiency_pct,
    s.sleep_consistency_pct,

    -- naps and workouts
    coalesce(n.nap_count, 0) as nap_count,
    n.nap_asleep_min,
    coalesce(w.workout_count, 0) as workout_count,
    w.workout_duration_min
from cycles as c
left join main_sleep as s using (cycle_start_at_utc)
left join naps as n using (cycle_start_at_utc)
left join workout_totals as w using (cycle_start_at_utc)
