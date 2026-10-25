-- All sleeps (main sleeps and naps) from both sources.
-- Each cycle's sleeps come from the same source int_cycles chose for that cycle, so a
-- cycle is never half API and half export. Sleeps whose cycle is unknown are kept (and
-- flagged by the relationships test) rather than silently dropped.

with sleeps as (
    select * from {{ ref('stg_api__sleeps') }}
    union all by name
    select * from {{ ref('stg_export__sleeps') }}
),

chosen as (
    select cycle_start_at_utc, source as chosen_source from {{ ref('int_cycles') }}
)

select sleeps.*
from sleeps
left join chosen using (cycle_start_at_utc)
where chosen.chosen_source is null or sleeps.source = chosen.chosen_source
