{#-
    Casts a column as numeric with or without precision/scale depending on
    adapter type. Dispatches under `cclf_cast_numeric` to avoid colliding with
    root projects or sibling packages that also define `cast_numeric`.
-#}

{%- macro cast_numeric(column_name) -%}

    {{ return(adapter.dispatch('cclf_cast_numeric', 'medicare_cclf_connector')(column_name)) }}

{%- endmacro -%}

{%- macro bigquery__cclf_cast_numeric(column_name) -%}

    cast( {{ column_name }} as numeric )

{%- endmacro -%}

{%- macro default__cclf_cast_numeric(column_name) -%}

    cast( {{ column_name }} as numeric(38,2) )

{%- endmacro -%}
