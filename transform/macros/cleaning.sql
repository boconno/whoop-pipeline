-- Helpers for turning raw text into typed, clean columns.
-- Every cast uses try_cast, so bad values become NULL instead of raising an error that
-- would print the value. The source tests (parseable_as etc.) count those cases.

-- Blank or whitespace-only text -> NULL.
{% macro clean_text(col) -%}
    nullif(trim({{ col }}), '')
{%- endmacro %}

-- Text -> number (DOUBLE by default); blanks and unparseable values -> NULL.
{% macro to_number(col, data_type='double') -%}
    try_cast({{ clean_text(col) }} as {{ data_type }})
{%- endmacro %}

-- Text -> BOOLEAN. Accepts true/false, yes/no, 1/0 in any case; anything else -> NULL.
{% macro to_bool(col) -%}
    case
        when lower(trim({{ col }})) in ('true', 'yes', '1') then true
        when lower(trim({{ col }})) in ('false', 'no', '0') then false
    end
{%- endmacro %}

-- 'UTC-05:00' (export) or '-05:00' (API) -> signed minutes, e.g. -300. Else NULL.
{% macro offset_minutes(col) -%}
    case
        when regexp_matches(trim({{ col }}), '^(UTC)?[+-][0-9]{2}:[0-9]{2}$') then
            (case when regexp_extract(trim({{ col }}), '([+-])', 1) = '-' then -1 else 1 end)
            * (
                cast(regexp_extract(trim({{ col }}), '([0-9]{2}):([0-9]{2})$', 1) as integer) * 60
                + cast(regexp_extract(trim({{ col }}), '([0-9]{2}):([0-9]{2})$', 2) as integer)
            )
    end
{%- endmacro %}

-- Signed minutes -> '+hh:mm' / '-hh:mm'.
{% macro format_offset(minutes) -%}
    case
        when {{ minutes }} is not null then
            (case when {{ minutes }} < 0 then '-' else '+' end)
            || lpad(cast(abs({{ minutes }}) // 60 as varchar), 2, '0')
            || ':'
            || lpad(cast(abs({{ minutes }}) % 60 as varchar), 2, '0')
    end
{%- endmacro %}

-- Export text 'YYYY-MM-DD HH:MM:SS' (local wall-clock time) -> TIMESTAMP, to the minute.
{% macro export_local_ts(col) -%}
    date_trunc('minute', try_cast({{ clean_text(col) }} as timestamp))
{%- endmacro %}

-- API text '2025-10-01T03:24:00.000Z' (UTC) -> TIMESTAMP in UTC, to the minute.
-- Truncating to the minute lets API and export rows share the same key.
{% macro api_utc_ts(col) -%}
    date_trunc('minute', try_cast(regexp_replace({{ clean_text(col) }}, 'Z$', '') as timestamp))
{%- endmacro %}

-- Local time minus its UTC offset = UTC (and the reverse).
{% macro local_to_utc(local_ts, offset_min) -%}
    ({{ local_ts }} - to_minutes(cast({{ offset_min }} as bigint)))
{%- endmacro %}

{% macro utc_to_local(utc_ts, offset_min) -%}
    ({{ utc_ts }} + to_minutes(cast({{ offset_min }} as bigint)))
{%- endmacro %}

-- Read a JSON field from an API payload as text.
{% macro json_text(path) -%}
    json_extract_string(payload, '{{ path }}')
{%- endmacro %}

-- A missing or unrecognised offset (NULL) takes the offset of the nearest earlier row,
-- or failing that the nearest later row, ordered by local time. Used for the export,
-- where the offset is needed to work out UTC. Pair with an `_is_inferred` flag.
{% macro fill_missing_offset(offset_min, order_by) -%}
    coalesce(
        {{ offset_min }},
        last_value({{ offset_min }} ignore nulls) over (
            order by {{ order_by }} rows between unbounded preceding and 1 preceding
        ),
        first_value({{ offset_min }} ignore nulls) over (
            order by {{ order_by }} rows between 1 following and unbounded following
        )
    )
{%- endmacro %}
