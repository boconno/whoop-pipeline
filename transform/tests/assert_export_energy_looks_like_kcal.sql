{{ config(severity='warn') }}

-- Checks the ASSUMPTION that the export's 'Energy burned (cal)' is kilocalories.
-- A completed day burns roughly 1,200-5,000 kcal; in small calories it would be
-- ~1,000x larger. Warns once per completed cycle outside 500-10,000. Returns no values.
-- A large count means the unit assumption is wrong; a handful may just be odd days.

select 1 as implausible_daily_kcal
from {{ ref('stg_export__cycles') }}
where cycle_end_at_utc is not null
  and energy_burned_kcal is not null
  and (energy_burned_kcal < 500 or energy_burned_kcal > 10000)
