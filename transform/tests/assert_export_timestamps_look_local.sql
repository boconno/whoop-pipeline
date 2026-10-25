{{ config(severity='warn') }}

-- Checks the ASSUMPTION that export times are local wall-clock time (not UTC).
-- Most people fall asleep between 18:00 and 04:00 local time. If fewer than 70% of main
-- sleeps start in that window, the times are probably not local (or you work nights).
-- Returns at most one row, with no values.

select 1 as sleep_onsets_not_at_night
from {{ ref('stg_export__sleeps') }}
where not coalesce(is_nap, false)
  and sleep_start_at_local is not null
having count(*) > 0
   and avg(case when hour(sleep_start_at_local) >= 18 or hour(sleep_start_at_local) < 4
       then 1.0 else 0.0 end) < 0.7
