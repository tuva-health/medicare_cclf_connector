{#

    This macro takes in a date column and date format (defaults to 'YYYY-MM-DD')
    then runs a try to cast macro based on the adapter type. Returns NULL
    casted as date if the try to cast fails or if the value is a CMS sentinel
    date ('1000-01-01', '9999-12-31', '10000101', '99991231').

    Dispatches under the package-specific name `cclf_try_to_cast_date` so root
    projects or sibling packages that define `try_to_cast_date` without CMS
    sentinel scrubbing cannot shadow this package's adapter implementations.

#}

{%- macro clean_source_value(column_name) -%}

    nullif(trim(cast({{ column_name }} as {{ dbt.type_string() }})), '')

{%- endmacro -%}

{%- macro try_to_cast_date(column_name, date_format='YYYY-MM-DD') -%}

    {{ return(adapter.dispatch('cclf_try_to_cast_date', 'medicare_cclf_connector')(column_name, date_format)) }}

{%- endmacro -%}

{%- macro bigquery__cclf_try_to_cast_date(column_name, date_format) -%}

    {%- set cleaned_value -%}
    {{ medicare_cclf_connector.clean_source_value(column_name) }}
    {%- endset -%}

    case
      when {{ cleaned_value }} in ('1000-01-01', '9999-12-31', '10000101', '99991231')
        then cast(null as date)
    {%- if date_format == 'YYYY-MM-DD HH:MI:SS' -%}
      else safe_cast(date({{ cleaned_value }}) as date)
    {%- else -%}
      else safe_cast({{ cleaned_value }} as date)
    {%- endif -%}
    end

{%- endmacro -%}

{%- macro default__cclf_try_to_cast_date(column_name, date_format) -%}

    {%- set cleaned_value -%}
    {{ medicare_cclf_connector.clean_source_value(column_name) }}
    {%- endset -%}

    case
      when {{ cleaned_value }} in ('1000-01-01', '9999-12-31', '10000101', '99991231')
        then cast(null as date)
      else try_cast( {{ cleaned_value }} as date )
    end

{%- endmacro -%}

{%- macro postgres__cclf_try_to_cast_date(column_name, date_format) -%}

    {%- set cleaned_value -%}
    {{ medicare_cclf_connector.clean_source_value(column_name) }}
    {%- endset -%}

    case
      when {{ cleaned_value }} in ('1000-01-01', '9999-12-31', '10000101', '99991231')
        then date(NULL)
    {%- if date_format == 'YYYY-MM-DD' -%}
      when {{ cleaned_value }} similar to '[0-9]{4}-[0-9]{2}-[0-9]{2}'
      then to_date( {{ cleaned_value }}, 'YYYY-MM-DD')
    {%- elif date_format == 'YYYYMMDD' -%}
      when {{ cleaned_value }} similar to '[0-9]{4}[0-9]{2}[0-9]{2}'
      then to_date( {{ cleaned_value }}, 'YYYYMMDD')
    {%- elif date_format == 'MM/DD/YYYY' -%}
      when {{ cleaned_value }} similar to '[0-9]{2}/[0-9]{2}/[0-9]{4}'
      then to_date( {{ cleaned_value }}, 'MM/DD/YYYY')
    {%- elif date_format == 'YYYY-MM-DD HH:MI:SS' -%}
      when {{ cleaned_value }} similar to '[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}'
      then to_date( {{ cleaned_value }}, 'YYYY-MM-DD HH:MI:SS')
    {%- endif -%}
      else date(NULL)
    end

{%- endmacro -%}

{%- macro redshift__cclf_try_to_cast_date(column_name, date_format) -%}

    {%- set cleaned_value -%}
    {{ medicare_cclf_connector.clean_source_value(column_name) }}
    {%- endset -%}

    case
      when {{ cleaned_value }} in ('1000-01-01', '9999-12-31', '10000101', '99991231')
        then date(NULL)
    {%- if date_format == 'YYYY-MM-DD' -%}
      when {{ cleaned_value }} similar to '\\d{4}-\\d{2}-\\d{2}'
      then to_date( {{ cleaned_value }}, 'YYYY-MM-DD')
    {%- elif date_format == 'YYYYMMDD' -%}
      when {{ cleaned_value }} similar to '\\d{4}\\d{2}\\d{2}'
      then to_date( {{ cleaned_value }}, 'YYYYMMDD')
    {%- elif date_format == 'MM/DD/YYYY' -%}
      when {{ cleaned_value }} similar to '\\d{2}/\\d{2}/\\d{4}'
      then to_date( {{ cleaned_value }}, 'MM/DD/YYYY')
    {%- elif date_format == 'YYYY-MM-DD HH:MI:SS' -%}
      when {{ cleaned_value }} similar to '\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}'
      then to_date( {{ cleaned_value }}, 'YYYY-MM-DD HH:MI:SS')
    {%- endif -%}
      else date(NULL)
    end

{%- endmacro -%}
