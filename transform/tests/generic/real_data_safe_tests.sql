-- Generic tests written so a failure only ever reports a COUNT of rows.
-- Each returns a constant marker column, never the offending values, so the output is
-- safe to share even when run against real health data. (dbt's built-in not_null, unique
-- and relationships tests also print only a count, as long as store_failures is off.)

-- Value outside [min_value, max_value]. NULLs pass (e.g. an in-progress cycle).
{% test in_range(model, column_name, min_value=none, max_value=none) %}
select 1 as out_of_range
from {{ model }}
where {{ column_name }} is not null
  and (
    false
    {% if min_value is not none %} or {{ column_name }} < {{ min_value }} {% endif %}
    {% if max_value is not none %} or {{ column_name }} > {{ max_value }} {% endif %}
  )
{% endtest %}

-- Raw text that is not blank but cannot be cast to data_type.
{% test parseable_as(model, column_name, data_type) %}
select 1 as unparseable
from {{ model }}
where nullif(trim({{ column_name }}), '') is not null
  and try_cast(trim({{ column_name }}) as {{ data_type }}) is null
{% endtest %}

-- Raw text that is not blank and not a recognised boolean.
{% test boolean_like(model, column_name) %}
select 1 as not_boolean
from {{ model }}
where nullif(trim({{ column_name }}), '') is not null
  and lower(trim({{ column_name }})) not in ('true', 'false', 'yes', 'no', '1', '0')
{% endtest %}

-- Raw text that is not blank and does not match a regular expression.
{% test matches_pattern(model, column_name, pattern) %}
select 1 as no_match
from {{ model }}
where nullif(trim({{ column_name }}), '') is not null
  and not regexp_matches(trim({{ column_name }}), '{{ pattern }}')
{% endtest %}

-- More than one row for the same combination of columns.
{% test unique_combination(model, combination) %}
select 1 as duplicate_key
from {{ model }}
group by {{ combination | join(', ') }}
having count(*) > 1
{% endtest %}
