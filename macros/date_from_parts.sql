{#

    This macro provides a cross-database compatible way to create a date from parts. Uses datefromparts for most databases and
    make_date for DuckDB.

#}

{%- macro date_from_parts(year, month, day=1) -%}

    {{ return(adapter.dispatch('cclf_date_from_parts', 'medicare_cclf_connector')(year, month, day)) }}

{%- endmacro -%}

{%- macro duckdb__cclf_date_from_parts(year, month, day) -%}

    make_date( {{ year }}, {{ month }}, {{ day }} )

{%- endmacro -%}

{%- macro default__cclf_date_from_parts(year, month, day) -%}

    datefromparts( {{ year }}, {{ month }}, {{ day }} )

{%- endmacro -%}
