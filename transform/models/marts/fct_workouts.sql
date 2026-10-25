-- One row per workout.

select * from {{ ref('int_workouts') }}
