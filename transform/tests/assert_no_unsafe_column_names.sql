-- Fails once per staging, intermediate or mart column whose name contains a space,
-- parenthesis or percent sign. Reads only column names (metadata), never data.
-- The refs below make dbt run this after every model is built.
-- depends_on: {{ ref('stg_export__cycles') }}
-- depends_on: {{ ref('stg_export__sleeps') }}
-- depends_on: {{ ref('stg_export__workouts') }}
-- depends_on: {{ ref('stg_api__cycles') }}
-- depends_on: {{ ref('stg_api__sleeps') }}
-- depends_on: {{ ref('stg_api__workouts') }}
-- depends_on: {{ ref('int_cycles') }}
-- depends_on: {{ ref('int_sleeps') }}
-- depends_on: {{ ref('int_workouts') }}
-- depends_on: {{ ref('fct_cycles') }}
-- depends_on: {{ ref('fct_sleeps') }}
-- depends_on: {{ ref('fct_workouts') }}

select table_schema, table_name, column_name
from information_schema.columns
where table_catalog = '{{ target.database }}'
  and table_schema in ('staging', 'intermediate', 'marts')
  and regexp_matches(column_name, '[ ()%]')
