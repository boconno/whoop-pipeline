{{ config(severity='warn') }}

-- Warns once per export row whose 'Cycle timezone' was blank or not an offset, so its
-- offset was copied from the nearest row. Usually a day with no data. Returns no values.
-- Near a daylight-saving change the copied offset can be an hour off for that row.

select 1 as inferred_offset from {{ ref('stg_export__cycles') }} where tz_offset_is_inferred
union all
select 1 from {{ ref('stg_export__sleeps') }} where tz_offset_is_inferred
union all
select 1 from {{ ref('stg_export__workouts') }} where tz_offset_is_inferred
