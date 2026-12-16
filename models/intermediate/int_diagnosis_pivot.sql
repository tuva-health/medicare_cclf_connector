/*
    CCLF4 CLM_PROD_TYPE_CD (IP v43 Table 17) is 'D' for the principal
    (sequence 1) and other diagnoses, 'E' for an external cause (accident)
    code and '1' for the first external cause code. The diagnosis positions
    come from the 'D' rows only; the Input Layer has no external cause field.
    The 'D' rows are numbered 1, 2, 3, ... in CLM_VAL_SQNC_NUM order, so the
    positions have no gaps whether the sequence counts within each product
    type or across all of them (see README, "Part A diagnosis codes").
*/
{%- set positions = [] -%}
{%- for i in range(1, 26) -%}
    {%- do positions.append(i | string) -%}
{%- endfor -%}

with diagnosis_rows as (

    select
          cur_clm_uniq_id
        , bene_mbi_id
        , current_bene_mbi_id
        , dgns_prcdr_icd_ind
        , clm_dgns_cd
        , clm_poa_ind
        , cast(dense_rank() over (
            partition by
                  cur_clm_uniq_id
                , bene_mbi_id
                , current_bene_mbi_id
                , dgns_prcdr_icd_ind
            order by cast(clm_val_sqnc_num as {{ dbt.type_int() }})
          ) as {{ dbt.type_string() }}) as diagnosis_position
    from {{ ref('int_diagnosis_deduped') }}
    where upper(trim(clm_prod_type_cd)) = 'D'

)

select
      cur_clm_uniq_id
    , bene_mbi_id
    , current_bene_mbi_id
    , dgns_prcdr_icd_ind
    , {{ dbt_utils.pivot(
          column='diagnosis_position'
        , values=positions
        , agg='max'
        , then_value='clm_dgns_cd'
        , else_value='null'
        , prefix='diagnosis_code_'
        , quote_identifiers=false
      ) }}
    , {{ dbt_utils.pivot(
          column='diagnosis_position'
        , values=positions
        , agg='max'
        , then_value='clm_poa_ind'
        , else_value='null'
        , prefix='diagnosis_poa_'
        , quote_identifiers=false
      ) }}
from diagnosis_rows
group by
      cur_clm_uniq_id
    , bene_mbi_id
    , current_bene_mbi_id
    , dgns_prcdr_icd_ind
