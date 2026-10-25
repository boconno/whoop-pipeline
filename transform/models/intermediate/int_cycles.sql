-- All cycles from both sources, one row per cycle start.
-- When a cycle exists in both, the API row wins; the export fills in older history.

with api as (
    select * from {{ ref('stg_api__cycles') }}
),

export as (
    select * from {{ ref('stg_export__cycles') }}
)

select * from api

union all by name

select * from export
where not exists (
    select 1 from api where api.cycle_start_at_utc = export.cycle_start_at_utc
)
