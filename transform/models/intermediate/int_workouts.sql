-- All workouts from both sources.
-- Each cycle's workouts come from the same source int_cycles chose for that cycle.
-- Workouts whose cycle is unknown are kept (and flagged by the relationships test).

with workouts as (
    select * from {{ ref('stg_api__workouts') }}
    union all by name
    select * from {{ ref('stg_export__workouts') }}
),

chosen as (
    select cycle_start_at_utc, source as chosen_source from {{ ref('int_cycles') }}
)

select workouts.*
from workouts
left join chosen using (cycle_start_at_utc)
where chosen.chosen_source is null or workouts.source = chosen.chosen_source
