{#-
    Shared Medicare demographic code mappings for eligibility.sql.
    Race uses Tuva race terminology descriptions (no Hispanic race, so 5 maps
    to 'other race').
-#}

{%- macro map_medicare_sex_code(column_name) -%}
    case {{ column_name }}
        when '0' then 'unknown'
        when '1' then 'male'
        when '2' then 'female'
    end
{%- endmacro -%}


{%- macro map_medicare_race_code(column_name) -%}
    case {{ column_name }}
        when '0' then 'unknown'
        when '1' then 'white'
        when '2' then 'black or african american'
        when '3' then 'other race'
        when '4' then 'asian'
        when '5' then 'other race'
        when '6' then 'american indian or alaska native'
    end
{%- endmacro -%}
