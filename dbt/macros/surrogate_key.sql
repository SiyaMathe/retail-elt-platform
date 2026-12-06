{#- Deterministic surrogate key: md5 of the '|'-joined, null-safe string values. Works on
    DuckDB and Snowflake, so keys are stable across targets. -#}
{% macro surrogate_key(columns) -%}
    md5(
    {%- for col in columns %}
        coalesce(cast({{ col }} as {{ dbt.type_string() }}), '_null_')
        {%- if not loop.last %} || '|' || {% endif -%}
    {% endfor %}
    )
{%- endmacro %}
