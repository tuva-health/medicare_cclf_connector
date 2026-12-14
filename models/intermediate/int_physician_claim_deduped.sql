/*
    Final Part B physician claim line assembly (CCLF5).
    Keeps final action lines from int_physician_claim_adr (each carrying its own
    line payment and allowed amounts), dedupes to one row per (claim, line,
    current MBI), and maps to the intermediate medical claim schema.
*/

with remove_dupes as (

    select *
    from (
        select
              cur_clm_uniq_id
            , clm_line_num
            , bene_mbi_id
            , current_bene_mbi_id
            , clm_from_dt
            , clm_thru_dt
            , clm_pos_cd
            , clm_line_from_dt
            , clm_line_thru_dt
            , clm_line_hcpcs_cd
            , clm_line_cvrd_pd_amt
            , clm_rndrg_prvdr_tax_num
            , rndrg_prvdr_npi_num
            , clm_efctv_dt
            , clm_line_alowd_chrg_amt
            , clm_line_srvc_unit_qty
            , clm_prvdr_spclty_cd
            , clm_type_cd
            {%- for i in range(1, 6) %}
            , hcpcs_{{ i }}_mdfr_cd
            {%- endfor %}
            {%- for i in range(1, 13) %}
            , clm_dgns_{{ i }}_cd
            {%- endfor %}
            , dgns_prcdr_icd_ind
            , cast(file_name as {{ dbt.type_string() }}) as file_name
            , file_date
            , row_number() over (
                partition by
                      cur_clm_uniq_id
                    , cast(clm_line_num as integer)
                    , current_bene_mbi_id
                order by
                      file_date desc
                    , clm_efctv_dt desc
                    , file_name desc
              ) as canonical_row_num
        from {{ ref('int_physician_claim_adr') }}
        where final_action_flag = 1
    ) as ranked
    where canonical_row_num = 1

)

, mapped as (

    select
          cast(cur_clm_uniq_id as {{ dbt.type_string() }}) as claim_id
        , cast(clm_line_num as integer) as claim_line_number
        , cast('professional' as {{ dbt.type_string() }}) as claim_type
        , cast(bene_mbi_id as {{ dbt.type_string() }}) as bene_mbi_id
        , cast(current_bene_mbi_id as {{ dbt.type_string() }}) as current_bene_mbi_id
        , cast(current_bene_mbi_id as {{ dbt.type_string() }}) as person_id
        , cast(current_bene_mbi_id as {{ dbt.type_string() }}) as member_id
        , cast('medicare' as {{ dbt.type_string() }}) as payer
        , cast('medicare' as {{ dbt.type_string() }}) as {{ quote_column('plan') }}
        , {{ try_to_cast_date('clm_from_dt', 'YYYY-MM-DD') }} as claim_start_date
        , {{ try_to_cast_date('clm_thru_dt', 'YYYY-MM-DD') }} as claim_end_date
        , {{ try_to_cast_date('clm_line_from_dt', 'YYYY-MM-DD') }} as claim_line_start_date
        , {{ try_to_cast_date('clm_line_thru_dt', 'YYYY-MM-DD') }} as claim_line_end_date
        , cast(null as date) as admission_date
        , cast(null as date) as discharge_date
        , cast(null as {{ dbt.type_string() }}) as admit_source_code
        , cast(null as {{ dbt.type_string() }}) as admit_type_code
        , cast(null as {{ dbt.type_string() }}) as discharge_disposition_code
        , cast(clm_pos_cd as {{ dbt.type_string() }}) as place_of_service_code
        , cast(null as {{ dbt.type_string() }}) as bill_type_code
        , cast(null as {{ dbt.type_string() }}) as ms_drg_code
        , cast(null as {{ dbt.type_string() }}) as apr_drg_code
        , cast(null as {{ dbt.type_string() }}) as revenue_center_code
        , {{ cast_numeric('clm_line_srvc_unit_qty') }} as service_unit_quantity
        , cast(clm_prvdr_spclty_cd as {{ dbt.type_string() }}) as claim_provider_specialty_code
        , cast(clm_line_hcpcs_cd as {{ dbt.type_string() }}) as hcpcs_code
        {%- for i in range(1, 6) %}
        , cast(hcpcs_{{ i }}_mdfr_cd as {{ dbt.type_string() }}) as hcpcs_modifier_{{ i }}
        {%- endfor %}
        , cast(clm_type_cd as {{ dbt.type_string() }}) as clm_type_cd
        , cast(rndrg_prvdr_npi_num as {{ dbt.type_string() }}) as rendering_npi
        , cast(clm_rndrg_prvdr_tax_num as {{ dbt.type_string() }}) as rendering_tin
        , cast(null as {{ dbt.type_string() }}) as billing_npi
        , cast(null as {{ dbt.type_string() }}) as billing_tin
        , cast(null as {{ dbt.type_string() }}) as facility_npi
        , {{ try_to_cast_date('clm_efctv_dt', 'YYYY-MM-DD') }} as paid_date
        , {{ cast_numeric('clm_line_cvrd_pd_amt') }} as paid_amount
        , {{ cast_numeric('clm_line_alowd_chrg_amt') }} as allowed_amount
        , {{ cast_numeric('clm_line_alowd_chrg_amt') }} as charge_amount
        , {{ cast_numeric('null') }} as coinsurance_amount
        , {{ cast_numeric('null') }} as copayment_amount
        , {{ cast_numeric('null') }} as deductible_amount
        , {{ cast_numeric('null') }} as total_cost_amount
        , cast(
            {{ cclf_icd_code_type("cast(dgns_prcdr_icd_ind as " ~ dbt.type_string() ~ ")", 'icd-10-cm', 'icd-9-cm') }}
            as {{ dbt.type_string() }}
          ) as diagnosis_code_type
        {%- for i in range(1, 13) %}
        , cast(clm_dgns_{{ i }}_cd as {{ dbt.type_string() }}) as diagnosis_code_{{ i }}
        {%- endfor %}
        , {{ cclf_numbered_columns('diagnosis_code_', 13, 25, null_fill=true) }}
        , {{ cclf_numbered_columns('diagnosis_poa_', 1, 25, null_fill=true) }}
        , cast(null as {{ dbt.type_string() }}) as procedure_code_type
        , {{ cclf_numbered_columns('procedure_code_', 1, 25, null_fill=true) }}
        , {{ cclf_numbered_columns('procedure_date_', 1, 25, cast_type='date', null_fill=true) }}
        , cast(1 as integer) as in_network_flag
        , cast('medicare cclf' as {{ dbt.type_string() }}) as data_source
        , cast(file_name as {{ dbt.type_string() }}) as file_name
        , cast(file_date as {{ dbt.type_string() }}) as ingest_datetime
    from remove_dupes

)

select
      mapped.*
    , {{ dbt_utils.generate_surrogate_key([
        "'physician'",
        'claim_id',
        'claim_line_number',
        'current_bene_mbi_id',
        'file_name',
        'ingest_datetime'
      ]) }} as branch_row_key
from mapped
