{{ config(severity='warn') }}

-- Warns once per cycle that is in BOTH the export and the API but whose key metrics
-- disagree beyond rounding. The API row is the one kept, so this is a heads-up, not an
-- error. Returns no values. Tolerances cover the export's rounding to whole numbers.
-- A cycle that was still in progress when the export was made has NULL export scores;
-- NULL comparisons are not flagged.

select 1 as disagreement
from {{ ref('stg_export__cycles') }} as e
inner join {{ ref('stg_api__cycles') }} as a using (cycle_start_at_utc)
where abs(e.recovery_score_pct - a.recovery_score_pct) > 1
   or abs(e.resting_hr_bpm - a.resting_hr_bpm) > 1
   or abs(e.hrv_ms - a.hrv_ms) > 1
   or abs(e.day_strain - a.day_strain) > 0.1
