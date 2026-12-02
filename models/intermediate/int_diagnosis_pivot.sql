/*
    CCLF4 CLM_PROD_TYPE_CD (IP v43 Table 17) is 'D' for the principal
    (sequence 1) and other diagnoses, 'E' for an external cause (accident)
    code and '1' for the first external cause code. The diagnosis positions
    come from the 'D' rows only; the Input Layer has no external cause field.
    The 'D' rows are numbered 1, 2, 3, ... in CLM_VAL_SQNC_NUM order, so the
    positions have no gaps whether the sequence counts within each product
    type or across all of them (see README, "Part A diagnosis codes").
*/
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

, diagnois_pivot as (

    select
          cur_clm_uniq_id
        , bene_mbi_id
        , current_bene_mbi_id
        , dgns_prcdr_icd_ind
        , {{ dbt_utils.pivot(
              column='diagnosis_position'
            , values=['1','2','3','4','5','6','7','8','9','10','11','12','13','14','15','16','17','18','19','20','21','22','23','24','25']
            , agg='max'
            , then_value='clm_dgns_cd'
            , else_value='null'
            , prefix='diagnosis_code_'
            , quote_identifiers=false
          ) }}
        , {{ dbt_utils.pivot(
              column='diagnosis_position'
            , values=['1','2','3','4','5','6','7','8','9','10','11','12','13','14','15','16','17','18','19','20','21','22','23','24','25']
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

)

select
      dx.cur_clm_uniq_id
    , dx.bene_mbi_id
    , dx.current_bene_mbi_id
    , dx.dgns_prcdr_icd_ind
    , dx.diagnosis_code_1
    , dx.diagnosis_code_2
    , dx.diagnosis_code_3
    , dx.diagnosis_code_4
    , dx.diagnosis_code_5
    , dx.diagnosis_code_6
    , dx.diagnosis_code_7
    , dx.diagnosis_code_8
    , dx.diagnosis_code_9
    , dx.diagnosis_code_10
    , dx.diagnosis_code_11
    , dx.diagnosis_code_12
    , dx.diagnosis_code_13
    , dx.diagnosis_code_14
    , dx.diagnosis_code_15
    , dx.diagnosis_code_16
    , dx.diagnosis_code_17
    , dx.diagnosis_code_18
    , dx.diagnosis_code_19
    , dx.diagnosis_code_20
    , dx.diagnosis_code_21
    , dx.diagnosis_code_22
    , dx.diagnosis_code_23
    , dx.diagnosis_code_24
    , dx.diagnosis_code_25
    , dx.diagnosis_poa_1
    , dx.diagnosis_poa_2
    , dx.diagnosis_poa_3
    , dx.diagnosis_poa_4
    , dx.diagnosis_poa_5
    , dx.diagnosis_poa_6
    , dx.diagnosis_poa_7
    , dx.diagnosis_poa_8
    , dx.diagnosis_poa_9
    , dx.diagnosis_poa_10
    , dx.diagnosis_poa_11
    , dx.diagnosis_poa_12
    , dx.diagnosis_poa_13
    , dx.diagnosis_poa_14
    , dx.diagnosis_poa_15
    , dx.diagnosis_poa_16
    , dx.diagnosis_poa_17
    , dx.diagnosis_poa_18
    , dx.diagnosis_poa_19
    , dx.diagnosis_poa_20
    , dx.diagnosis_poa_21
    , dx.diagnosis_poa_22
    , dx.diagnosis_poa_23
    , dx.diagnosis_poa_24
    , dx.diagnosis_poa_25
from diagnois_pivot as dx
