{% macro extract_year(date_col) %}
    {%- if target.type in ['snowflake', 'fabric', 'databricks', 'spark'] -%}
        YEAR({{ date_col }})
    {%- else -%}
        EXTRACT(YEAR FROM {{ date_col }})
    {%- endif -%}
{% endmacro %}
