-- One row per sleep, including naps.

select * from {{ ref('int_sleeps') }}
