/*
    Part B physician related-claims adjustment logic (CCLF IP v43 5.1 to 5.3).
    Excludes denied claims (CLM_CARR_PMT_DNL_CD and CLM_PRCSG_IND_CD), dedupes
    re-delivered claim line versions to the most recent file, then runs the
    shared related-claim cancellation matcher on the Part B natural key
    (CLM_CNTL_NUM, CLM_LINE_NUM, most recent MBI).
*/

with paid_claims as (

    select
          cast(cur_clm_uniq_id as {{ dbt.type_string() }}) as cur_clm_uniq_id
        , cast(clm_line_num as {{ dbt.type_string() }}) as clm_line_num
        , cast(bene_mbi_id as {{ dbt.type_string() }}) as bene_mbi_id
        , cast(current_bene_mbi_id as {{ dbt.type_string() }}) as current_bene_mbi_id
        , cast(clm_type_cd as {{ dbt.type_string() }}) as clm_type_cd
        , cast(clm_from_dt as {{ dbt.type_string() }}) as clm_from_dt
        , cast(clm_thru_dt as {{ dbt.type_string() }}) as clm_thru_dt
        , cast(clm_prvdr_spclty_cd as {{ dbt.type_string() }}) as clm_prvdr_spclty_cd
        , cast(clm_pos_cd as {{ dbt.type_string() }}) as clm_pos_cd
        , cast(clm_line_from_dt as {{ dbt.type_string() }}) as clm_line_from_dt
        , cast(clm_line_thru_dt as {{ dbt.type_string() }}) as clm_line_thru_dt
        , cast(clm_line_hcpcs_cd as {{ dbt.type_string() }}) as clm_line_hcpcs_cd
        , clm_line_cvrd_pd_amt
        , cast(clm_rndrg_prvdr_tax_num as {{ dbt.type_string() }}) as clm_rndrg_prvdr_tax_num
        , cast(rndrg_prvdr_npi_num as {{ dbt.type_string() }}) as rndrg_prvdr_npi_num
        , cast(clm_adjsmt_type_cd as {{ dbt.type_string() }}) as clm_adjsmt_type_cd
        , cast(clm_efctv_dt as {{ dbt.type_string() }}) as clm_efctv_dt
        , cast(clm_cntl_num as {{ dbt.type_string() }}) as clm_cntl_num
        , clm_line_alowd_chrg_amt
        , cast(clm_line_srvc_unit_qty as {{ dbt.type_string() }}) as clm_line_srvc_unit_qty
        {%- for i in range(1, 6) %}
        , cast(hcpcs_{{ i }}_mdfr_cd as {{ dbt.type_string() }}) as hcpcs_{{ i }}_mdfr_cd
        {%- endfor %}
        {%- for i in range(1, 9) %}
        , cast(clm_dgns_{{ i }}_cd as {{ dbt.type_string() }}) as clm_dgns_{{ i }}_cd
        {%- endfor %}
        , cast(dgns_prcdr_icd_ind as {{ dbt.type_string() }}) as dgns_prcdr_icd_ind
        {%- for i in range(9, 13) %}
        , cast(clm_dgns_{{ i }}_cd as {{ dbt.type_string() }}) as clm_dgns_{{ i }}_cd
        {%- endfor %}
        , file_name
        , file_date
    from {{ ref('int_partb_physicians_normalized') }}
    where not (
        (upper(trim(cast(clm_prcsg_ind_cd as {{ dbt.type_string() }}))) not in ('A', 'O', 'S', 'R'))
        or coalesce(cast(clm_carr_pmt_dnl_cd as {{ dbt.type_string() }}), '') = '0'
    )

)

, normalized_data as (

    select *
    from (
        select
              paid_claims.*
            , row_number() over (
                partition by
                      cur_clm_uniq_id
                    , clm_line_num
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
    related_key_cols=['clm_cntl_num', 'clm_line_num', 'current_bene_mbi_id'],
    version_key_cols=['cur_clm_uniq_id', 'clm_line_num', 'clm_adjsmt_type_cd', 'clm_efctv_dt'],
    payment_col='clm_line_cvrd_pd_amt'
) }}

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
    , case
        when clm_adjsmt_type_cd = '1' then match_pmt_amt * -1
        else match_pmt_amt
      end as clm_line_cvrd_pd_amt
    , clm_rndrg_prvdr_tax_num
    , rndrg_prvdr_npi_num
    , clm_adjsmt_type_cd
    , clm_efctv_dt
    , clm_cntl_num
    , case
        when clm_adjsmt_type_cd = '1' then {{ try_to_cast_numeric('clm_line_alowd_chrg_amt') }} * -1
        else {{ try_to_cast_numeric('clm_line_alowd_chrg_amt') }}
      end as clm_line_alowd_chrg_amt
    , clm_line_srvc_unit_qty
    , clm_prvdr_spclty_cd
    , clm_type_cd
    {%- for i in range(1, 6) %}
    , hcpcs_{{ i }}_mdfr_cd
    {%- endfor %}
    {%- for i in range(1, 9) %}
    , clm_dgns_{{ i }}_cd
    {%- endfor %}
    , dgns_prcdr_icd_ind
    {%- for i in range(9, 13) %}
    , clm_dgns_{{ i }}_cd
    {%- endfor %}
    , file_name
    , file_date
    , final_action_flag
from cancellation_matching
