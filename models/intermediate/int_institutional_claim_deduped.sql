/*
    Final institutional claim assembly (CCLF1 header + CCLF2 revenue center +
    CCLF3 procedure pivot + CCLF4 diagnosis pivot).

    Keeps final action claims from int_institutional_claim_adr, attaches
    revenue center lines and pivoted diagnosis/procedure codes, dedupes to one
    row per (claim, line, current MBI), and applies CCLF IP 3.5 payment logic
    (use line-level payments only when they sum to the header payment).
*/

with filter_claims as (

    select
          cur_clm_uniq_id
        , bene_mbi_id
        , current_bene_mbi_id
        , clm_from_dt
        , clm_thru_dt
        , clm_bill_fac_type_cd
        , clm_bill_clsfctn_cd
        , clm_pmt_amt
        , bene_ptnt_stus_cd
        , dgns_drg_cd
        , ccn
        , clm_type_cd
        , fac_prvdr_npi_num
        , othr_prvdr_npi_num
        , atndg_prvdr_npi_num
        , oprtg_prvdr_npi_num
        , clm_adjsmt_type_cd
        , clm_efctv_dt
        , clm_admsn_type_cd
        , clm_admsn_src_cd
        , clm_bill_freq_cd
        , dgns_prcdr_icd_ind
        , clm_mdcr_instnl_tot_chrg_amt
        , clm_blg_prvdr_oscar_num
        , clm_blg_prvdr_npi_num
        , file_name
        , file_date
    from {{ ref('int_institutional_claim_adr') }}
    where final_action_flag = 1

)

, add_claim_line_details as (

    select
          filter_claims.cur_clm_uniq_id
        , filter_claims.bene_mbi_id
        , filter_claims.current_bene_mbi_id
        , filter_claims.clm_from_dt
        , filter_claims.clm_thru_dt
        , filter_claims.clm_bill_fac_type_cd
        , filter_claims.clm_bill_clsfctn_cd
        , filter_claims.clm_pmt_amt
        , filter_claims.bene_ptnt_stus_cd
        , filter_claims.dgns_drg_cd
        , filter_claims.ccn
        , filter_claims.clm_type_cd
        , filter_claims.fac_prvdr_npi_num
        , filter_claims.othr_prvdr_npi_num
        , filter_claims.atndg_prvdr_npi_num
        , filter_claims.oprtg_prvdr_npi_num
        , filter_claims.clm_adjsmt_type_cd
        , filter_claims.clm_efctv_dt
        , filter_claims.clm_admsn_type_cd
        , filter_claims.clm_admsn_src_cd
        , filter_claims.clm_bill_freq_cd
        , filter_claims.dgns_prcdr_icd_ind
        , filter_claims.clm_mdcr_instnl_tot_chrg_amt
        , filter_claims.clm_blg_prvdr_oscar_num
        , filter_claims.clm_blg_prvdr_npi_num
        , filter_claims.file_name
        , filter_claims.file_date
        , revenue_center.clm_line_num
        , revenue_center.clm_line_from_dt
        , revenue_center.clm_line_thru_dt
        , revenue_center.clm_line_prod_rev_ctr_cd
        , revenue_center.clm_line_hcpcs_cd
        , revenue_center.clm_line_srvc_unit_qty
        , revenue_center.clm_line_cvrd_pd_amt
        {%- for i in range(1, 6) %}
        , revenue_center.hcpcs_{{ i }}_mdfr_cd
        {%- endfor %}
        , diagnosis_pivot.dgns_prcdr_icd_ind as diagnosis_icd_ind
        , {{ cclf_numbered_columns('diagnosis_code_', 1, 25, table_alias='diagnosis_pivot') }}
        , {{ cclf_numbered_columns('diagnosis_poa_', 1, 25, table_alias='diagnosis_pivot') }}
        , procedure_pivot.dgns_prcdr_icd_ind as procedure_icd_ind
        , {{ cclf_numbered_columns('procedure_code_', 1, 25, table_alias='procedure_pivot') }}
        , {{ cclf_numbered_columns('procedure_date_', 1, 25, table_alias='procedure_pivot') }}
    from filter_claims
    left join {{ ref('int_revenue_center_deduped') }} as revenue_center
        on filter_claims.cur_clm_uniq_id = revenue_center.cur_clm_uniq_id
        /*
            CCLF2 carries PRVDR_OSCAR_NUM, so match to the header's
            PRVDR_OSCAR_NUM (ccn) rather than CLM_BLG_PRVDR_OSCAR_NUM (IP v43 2.8).
        */
        and filter_claims.ccn = revenue_center.prvdr_oscar_num
        and filter_claims.clm_from_dt = revenue_center.clm_from_dt
        and filter_claims.clm_thru_dt = revenue_center.clm_thru_dt
        and filter_claims.current_bene_mbi_id = revenue_center.current_bene_mbi_id
    left join {{ ref('int_diagnosis_pivot') }} as diagnosis_pivot
        on filter_claims.cur_clm_uniq_id = diagnosis_pivot.cur_clm_uniq_id
        and filter_claims.current_bene_mbi_id = diagnosis_pivot.current_bene_mbi_id
    left join {{ ref('int_procedure_pivot') }} as procedure_pivot
        on filter_claims.cur_clm_uniq_id = procedure_pivot.cur_clm_uniq_id
        and filter_claims.current_bene_mbi_id = procedure_pivot.current_bene_mbi_id

)

, remove_dupes as (

    select *
    from (
        select
              add_claim_line_details.*
            , row_number() over (
                partition by
                      cur_clm_uniq_id
                    , coalesce(cast(clm_line_num as integer), 1)
                    , current_bene_mbi_id
                order by
                      file_date desc
                    , clm_efctv_dt desc
                    , file_name desc
              ) as canonical_row_num
        from add_claim_line_details
    ) as ranked
    where canonical_row_num = 1

)

/*
    CCLF IP 3.5: rely on revenue center line payments only when they sum to the
    header payment amount; aggregate on the narrow key to avoid sorting all
    pivoted diagnosis/procedure columns in a window buffer.
*/
, claim_line_totals as (

    select
          cur_clm_uniq_id
        , sum({{ cast_numeric('clm_line_cvrd_pd_amt') }}) as sum_clm_line_cvrd_pd_amt
    from remove_dupes
    group by cur_clm_uniq_id

)

, mapped as (

    select
          cast(remove_dupes.cur_clm_uniq_id as {{ dbt.type_string() }}) as claim_id
          /* fill in line number for claims with no revenue center details */
        , cast(coalesce(cast(clm_line_num as integer), 1) as integer) as claim_line_number
        , cast('institutional' as {{ dbt.type_string() }}) as claim_type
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
          /* CMS sends '~' as the admission type on claims with no admission */
        , case
            when {{ cclf_placeholder_to_null('clm_admsn_type_cd') }} is not null
            then {{ try_to_cast_date('clm_from_dt', 'YYYY-MM-DD') }}
            else cast(null as date)
          end as admission_date
        , case
            when {{ cclf_placeholder_to_null('clm_admsn_type_cd') }} is not null
            then {{ try_to_cast_date('clm_thru_dt', 'YYYY-MM-DD') }}
            else cast(null as date)
          end as discharge_date
        , cast(clm_admsn_src_cd as {{ dbt.type_string() }}) as admit_source_code
        , cast(clm_admsn_type_cd as {{ dbt.type_string() }}) as admit_type_code
        /*
            Pad patient status to two digits for the readmissions mart; map
            blank or '~' placeholder to null before padding so it never becomes '0~'.
        */
        , cast(
            case
                when nullif(trim(bene_ptnt_stus_cd), '') is not null
                    and {{ cclf_placeholder_to_null('bene_ptnt_stus_cd') }} is not null
                then right(concat('00', trim(bene_ptnt_stus_cd)), 2)
            end as {{ dbt.type_string() }}
          ) as discharge_disposition_code
        , cast(null as {{ dbt.type_string() }}) as place_of_service_code
        , cast(
            {{ dbt.concat(['clm_bill_fac_type_cd', 'clm_bill_clsfctn_cd', 'clm_bill_freq_cd']) }}
            as {{ dbt.type_string() }}
          ) as bill_type_code
        , cast('ms-drg' as {{ dbt.type_string() }}) as drg_code_type
        /*
            DGNS_DRG_CD is four characters with a leading zero; MS-DRGs have three.
            Map '0000' / blank to null and preserve '~' for medical_claim placeholder handling.
        */
        , cast(
            case
                when ltrim(trim(dgns_drg_cd), '0') = '' then null
                else right(trim(dgns_drg_cd), 3)
            end as {{ dbt.type_string() }}
          ) as drg_code
        , cast(clm_line_prod_rev_ctr_cd as {{ dbt.type_string() }}) as revenue_center_code
        , {{ cast_numeric('clm_line_srvc_unit_qty') }} as service_unit_quantity
        , cast(clm_line_hcpcs_cd as {{ dbt.type_string() }}) as hcpcs_code
        {%- for i in range(1, 6) %}
        , cast(hcpcs_{{ i }}_mdfr_cd as {{ dbt.type_string() }}) as hcpcs_modifier_{{ i }}
        {%- endfor %}
        , cast(ccn as {{ dbt.type_string() }}) as ccn
        , cast(clm_type_cd as {{ dbt.type_string() }}) as claim_type_code
        , cast(othr_prvdr_npi_num as {{ dbt.type_string() }}) as other_npi
        , cast(atndg_prvdr_npi_num as {{ dbt.type_string() }}) as attending_npi
        , cast(oprtg_prvdr_npi_num as {{ dbt.type_string() }}) as operating_npi
        , cast(atndg_prvdr_npi_num as {{ dbt.type_string() }}) as rendering_npi
        , cast(null as {{ dbt.type_string() }}) as rendering_tin
        , cast(clm_blg_prvdr_npi_num as {{ dbt.type_string() }}) as billing_npi
        , cast(null as {{ dbt.type_string() }}) as billing_tin
        , cast(fac_prvdr_npi_num as {{ dbt.type_string() }}) as facility_npi
        , {{ try_to_cast_date('clm_efctv_dt', 'YYYY-MM-DD') }} as paid_date
        , case
            when {{ cast_numeric('remove_dupes.clm_pmt_amt') }} = claim_line_totals.sum_clm_line_cvrd_pd_amt
            then {{ cast_numeric('remove_dupes.clm_line_cvrd_pd_amt') }}
            when coalesce(cast(remove_dupes.clm_line_num as integer), 1) = 1
            then {{ cast_numeric('remove_dupes.clm_pmt_amt') }}
            else {{ cast_numeric('0') }}
          end as paid_amount
        , {{ cast_numeric('null') }} as allowed_amount
        , {{ cast_numeric(
            "case when clm_line_prod_rev_ctr_cd = '0001' then clm_mdcr_instnl_tot_chrg_amt else null end"
          ) }} as charge_amount
        , {{ cast_numeric('null') }} as coinsurance_amount
        , {{ cast_numeric('null') }} as copayment_amount
        , {{ cast_numeric('null') }} as deductible_amount
        , {{ cast_numeric('null') }} as total_cost_amount
        , cast(
            {{ cclf_icd_code_type("cast(diagnosis_icd_ind as " ~ dbt.type_string() ~ ")", 'icd-10-cm', 'icd-9-cm') }}
            as {{ dbt.type_string() }}
          ) as diagnosis_code_type
        , {{ cclf_numbered_columns('diagnosis_code_', 1, 25, cast_type=dbt.type_string()) }}
        , {{ cclf_numbered_columns('diagnosis_poa_', 1, 25, cast_type=dbt.type_string()) }}
        , cast(
            {{ cclf_icd_code_type("cast(procedure_icd_ind as " ~ dbt.type_string() ~ ")", 'icd-10-pcs', 'icd-9-pcs') }}
            as {{ dbt.type_string() }}
          ) as procedure_code_type
        , {{ cclf_numbered_columns('procedure_code_', 1, 25, cast_type=dbt.type_string()) }}
        , {{ cclf_numbered_columns('procedure_date_', 1, 25, date_cast=true) }}
        , cast(1 as integer) as in_network_flag
        , cast('medicare cclf' as {{ dbt.type_string() }}) as data_source
        , file_name
        , cast(file_date as date) as file_date
        , cast(file_date as {{ dbt.type_string() }}) as ingest_datetime
    from remove_dupes
    left join claim_line_totals
        on remove_dupes.cur_clm_uniq_id = claim_line_totals.cur_clm_uniq_id

)

select
      mapped.*
    , {{ dbt_utils.generate_surrogate_key([
        "'institutional'",
        'claim_id',
        'claim_line_number',
        'current_bene_mbi_id',
        'file_name',
        'ingest_datetime'
      ]) }} as branch_row_key
from mapped
