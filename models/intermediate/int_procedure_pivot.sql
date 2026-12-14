{%- set positions = [] -%}
{%- for i in range(1, 26) -%}
    {%- do positions.append(i | string) -%}
{%- endfor -%}

select
      cur_clm_uniq_id
    , bene_mbi_id
    , current_bene_mbi_id
    , dgns_prcdr_icd_ind
    , {{ dbt_utils.pivot(
          column='clm_val_sqnc_num'
        , values=positions
        , agg='max'
        , then_value='clm_prcdr_cd'
        , else_value='null'
        , prefix='procedure_code_'
        , quote_identifiers=false
      ) }}
    , {{ dbt_utils.pivot(
          column='clm_val_sqnc_num'
        , values=positions
        , agg='max'
        , then_value='clm_prcdr_prfrm_dt'
        , else_value='null'
        , prefix='procedure_date_'
        , quote_identifiers=false
      ) }}
from {{ ref('int_procedure_deduped') }}
group by
      cur_clm_uniq_id
    , bene_mbi_id
    , current_bene_mbi_id
    , dgns_prcdr_icd_ind
