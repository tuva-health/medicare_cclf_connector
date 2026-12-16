/*
    Part A institutional related-claims adjustment logic (CCLF IP v43 5.1 to 5.3).
    Drops unpaid claims, dedupes re-delivered claim versions to the most recent
    file, then runs the shared related-claim cancellation matcher on the Part A
    natural key (CLM_BLG_PRVDR_OSCAR_NUM, CLM_FROM_DT, CLM_THRU_DT, most recent
    MBI). Cancellation amounts are negated for beneficiary-level debit/credit
    totals (IP 5.3.1); final action claims keep their own amounts.
*/

with paid_claims as (

    select
          cast(cur_clm_uniq_id as {{ dbt.type_string() }}) as cur_clm_uniq_id
        , cast(prvdr_oscar_num as {{ dbt.type_string() }}) as ccn
        , cast(bene_mbi_id as {{ dbt.type_string() }}) as bene_mbi_id
        , cast(current_bene_mbi_id as {{ dbt.type_string() }}) as current_bene_mbi_id
        , cast(clm_type_cd as {{ dbt.type_string() }}) as clm_type_cd
        , cast(clm_from_dt as {{ dbt.type_string() }}) as clm_from_dt
        , cast(clm_thru_dt as {{ dbt.type_string() }}) as clm_thru_dt
        , cast(clm_bill_fac_type_cd as {{ dbt.type_string() }}) as clm_bill_fac_type_cd
        , cast(clm_bill_clsfctn_cd as {{ dbt.type_string() }}) as clm_bill_clsfctn_cd
        , clm_pmt_amt
        , cast(bene_ptnt_stus_cd as {{ dbt.type_string() }}) as bene_ptnt_stus_cd
        , cast(dgns_drg_cd as {{ dbt.type_string() }}) as dgns_drg_cd
        , cast(fac_prvdr_npi_num as {{ dbt.type_string() }}) as fac_prvdr_npi_num
        , cast(oprtg_prvdr_npi_num as {{ dbt.type_string() }}) as oprtg_prvdr_npi_num
        , cast(atndg_prvdr_npi_num as {{ dbt.type_string() }}) as atndg_prvdr_npi_num
        , cast(othr_prvdr_npi_num as {{ dbt.type_string() }}) as othr_prvdr_npi_num
        , cast(clm_adjsmt_type_cd as {{ dbt.type_string() }}) as clm_adjsmt_type_cd
        , cast(clm_efctv_dt as {{ dbt.type_string() }}) as clm_efctv_dt
        , cast(clm_admsn_type_cd as {{ dbt.type_string() }}) as clm_admsn_type_cd
        , cast(clm_admsn_src_cd as {{ dbt.type_string() }}) as clm_admsn_src_cd
        , cast(clm_bill_freq_cd as {{ dbt.type_string() }}) as clm_bill_freq_cd
        , cast(dgns_prcdr_icd_ind as {{ dbt.type_string() }}) as dgns_prcdr_icd_ind
        , clm_mdcr_instnl_tot_chrg_amt
        , cast(clm_blg_prvdr_oscar_num as {{ dbt.type_string() }}) as clm_blg_prvdr_oscar_num
        , cast(clm_blg_prvdr_npi_num as {{ dbt.type_string() }}) as clm_blg_prvdr_npi_num
        , file_name
        , file_date
    from {{ ref('int_parta_claims_header_normalized') }}
    -- Exclude unpaid claims
    where nullif(trim(cast(nullif(clm_mdcr_npmt_rsn_cd, '~') as {{ dbt.type_string() }})), '') is null

)

/*
    Dedupe re-delivered copies of the same claim version. A claim version is
    identified by its claim ID, adjustment type and effective date; the most
    recently delivered copy wins.
*/
, normalized_data as (

    select *
    from (
        select
              paid_claims.*
            , row_number() over (
                partition by
                      cur_clm_uniq_id
                    , clm_adjsmt_type_cd
                    , clm_efctv_dt
                order by file_date desc
              ) as normalized_row_num
        from paid_claims
    ) ranked
    where normalized_row_num = 1

)

, {{ cclf_match_related_claims(
    input_cte='normalized_data',
    related_key_cols=['clm_blg_prvdr_oscar_num', 'clm_from_dt', 'clm_thru_dt', 'current_bene_mbi_id'],
    version_key_cols=['cur_clm_uniq_id', 'clm_adjsmt_type_cd', 'clm_efctv_dt'],
    payment_col='clm_pmt_amt'
) }}

select
      cur_clm_uniq_id
    , bene_mbi_id
    , current_bene_mbi_id
    , clm_from_dt
    , clm_thru_dt
    , clm_bill_fac_type_cd
    , clm_bill_clsfctn_cd
    , case
        when clm_adjsmt_type_cd = '1' then match_pmt_amt * -1
        else match_pmt_amt
      end as clm_pmt_amt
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
    , case
        when clm_adjsmt_type_cd = '1' then {{ try_to_cast_numeric('clm_mdcr_instnl_tot_chrg_amt') }} * -1
        else {{ try_to_cast_numeric('clm_mdcr_instnl_tot_chrg_amt') }}
      end as clm_mdcr_instnl_tot_chrg_amt
    , clm_blg_prvdr_oscar_num
    , clm_blg_prvdr_npi_num
    , file_name
    , file_date
    , final_action_flag
from cancellation_matching
