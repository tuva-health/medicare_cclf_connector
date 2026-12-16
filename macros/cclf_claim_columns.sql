{#-
    Shared column-projection helpers for medical claim models so numbered
    diagnosis/POA/procedure columns and ICD indicator mappings are defined once.
-#}

{%- macro cclf_numbered_columns(
    prefix,
    start=1,
    end=25,
    table_alias=none,
    cast_type=none,
    null_fill=false,
    date_cast=false
) -%}
    {%- for i in range(start, end + 1) -%}
        {%- set col_name = prefix ~ i -%}
        {%- set qualified = (table_alias ~ '.' ~ col_name) if table_alias else col_name -%}
        {%- if not loop.first %}
        , {% endif -%}
        {%- if null_fill -%}
            cast(null as {{ cast_type if cast_type else dbt.type_string() }}) as {{ col_name }}
        {%- elif date_cast -%}
            {{ medicare_cclf_connector.try_to_cast_date(qualified, 'YYYY-MM-DD') }} as {{ col_name }}
        {%- elif cast_type -%}
            cast({{ qualified }} as {{ cast_type }}) as {{ col_name }}
        {%- else -%}
            {{ qualified }}
        {%- endif -%}
    {%- endfor -%}
{%- endmacro -%}


{%- macro cclf_icd_code_type(icd_ind_col, icd10_code, icd9_code) -%}
    case
        when {{ icd_ind_col }} = '0' then '{{ icd10_code }}'
        when {{ icd_ind_col }} = '9' then '{{ icd9_code }}'
    end
{%- endmacro -%}
