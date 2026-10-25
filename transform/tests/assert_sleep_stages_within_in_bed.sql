-- Fails once per sleep whose stage durations (light + deep + REM + awake) add up to more
-- than its in-bed duration. Allows 1 minute for rounding. Returns no values.

select 1 as stages_exceed_in_bed
from {{ ref('fct_sleeps') }}
where in_bed_min is not null
  and coalesce(light_sleep_min, 0)
    + coalesce(deep_sleep_min, 0)
    + coalesce(rem_sleep_min, 0)
    + coalesce(awake_min, 0) > in_bed_min + 1
