/*
    Part D pharmacy adjustment logic (CCLF IP v43 5.1.2, 3.3).
    Dedupes identical claim deliveries to the latest file, then ranks each
    related set so row_num = 1 marks the most recent claim (ordered by
    file_date, CLM_EFCTV_DT, CLM_IDR_LD_DT, CLM_ADJSMT_TYPE_CD [2, 1, 0],
    CUR_CLM_UNIQ_ID, with explicit is-null keys so nulls sort last on every
    warehouse).
*/

with staged_data as (

    select
          cast(cur_clm_uniq_id as {{ dbt.type_string() }}) as cur_clm_uniq_id
        , cast(bene_mbi_id as {{ dbt.type_string() }}) as bene_mbi_id
        , cast(current_bene_mbi_id as {{ dbt.type_string() }}) as current_bene_mbi_id
        , cast(bene_hic_num as {{ dbt.type_string() }}) as bene_hic_num
        , cast(clm_line_ndc_cd as {{ dbt.type_string() }}) as clm_line_ndc_cd
        , cast(clm_line_from_dt as {{ dbt.type_string() }}) as clm_line_from_dt
        , cast(prvdr_srvc_id_qlfyr_cd as {{ dbt.type_string() }}) as prvdr_srvc_id_qlfyr_cd
        , cast(clm_srvc_prvdr_gnrc_id_num as {{ dbt.type_string() }}) as clm_srvc_prvdr_gnrc_id_num
        , cast(clm_dspnsng_stus_cd as {{ dbt.type_string() }}) as clm_dspnsng_stus_cd
        , cast(clm_line_srvc_unit_qty as {{ dbt.type_string() }}) as clm_line_srvc_unit_qty
        , cast(clm_line_days_suply_qty as {{ dbt.type_string() }}) as clm_line_days_suply_qty
        , cast(prvdr_prsbng_id_qlfyr_cd as {{ dbt.type_string() }}) as prvdr_prsbng_id_qlfyr_cd
        , cast(clm_prsbng_prvdr_gnrc_id_num as {{ dbt.type_string() }}) as clm_prsbng_prvdr_gnrc_id_num
        , cast(clm_line_bene_pmt_amt as {{ dbt.type_string() }}) as clm_line_bene_pmt_amt
        , cast(clm_adjsmt_type_cd as {{ dbt.type_string() }}) as clm_adjsmt_type_cd
        , {{ try_to_cast_date('clm_efctv_dt') }} as clm_efctv_dt_parsed
        , {{ try_to_cast_date('clm_idr_ld_dt') }} as clm_idr_ld_dt_parsed
        , cast(clm_line_rx_srvc_rfrnc_num as {{ dbt.type_string() }}) as clm_line_rx_srvc_rfrnc_num
        , cast(clm_line_rx_fill_num as {{ dbt.type_string() }}) as clm_line_rx_fill_num
        , file_name
        , file_date
    from {{ ref('int_partd_claims_normalized') }}

)

, normalized_data as (

    select *
    from (
        select
              staged_data.*
            , row_number() over (
                partition by
                      cur_clm_uniq_id
                    , current_bene_mbi_id
                    , bene_hic_num
                    , clm_line_ndc_cd
                    , clm_line_from_dt
                    , prvdr_srvc_id_qlfyr_cd
                    , clm_srvc_prvdr_gnrc_id_num
                    , clm_dspnsng_stus_cd
                    , clm_line_srvc_unit_qty
                    , clm_line_days_suply_qty
                    , prvdr_prsbng_id_qlfyr_cd
                    , clm_prsbng_prvdr_gnrc_id_num
                    , clm_line_bene_pmt_amt
                    , clm_adjsmt_type_cd
                    , clm_line_rx_srvc_rfrnc_num
                    , clm_line_rx_fill_num
                order by file_date desc
              ) as normalized_row_num
        from staged_data
    ) ranked
    where normalized_row_num = 1

)

select
      cur_clm_uniq_id
    , bene_mbi_id
    , current_bene_mbi_id
    , bene_hic_num
    , clm_line_ndc_cd
    , clm_line_from_dt
    , prvdr_srvc_id_qlfyr_cd
    , clm_srvc_prvdr_gnrc_id_num
    , clm_dspnsng_stus_cd
    , clm_line_srvc_unit_qty
    , clm_line_days_suply_qty
    , prvdr_prsbng_id_qlfyr_cd
    , clm_prsbng_prvdr_gnrc_id_num
    , clm_line_bene_pmt_amt
    , clm_adjsmt_type_cd
    , clm_line_rx_srvc_rfrnc_num
    , clm_line_rx_fill_num
    , file_name
    , file_date
    , row_number() over (
        partition by
              clm_line_from_dt
            , prvdr_srvc_id_qlfyr_cd
            , clm_srvc_prvdr_gnrc_id_num
            , clm_dspnsng_stus_cd
            , clm_line_rx_srvc_rfrnc_num
            , clm_line_rx_fill_num
        order by
              case when file_date is null then 1 else 0 end
            , file_date desc
            , case when clm_efctv_dt_parsed is null then 1 else 0 end
            , clm_efctv_dt_parsed desc
            , case when clm_idr_ld_dt_parsed is null then 1 else 0 end
            , clm_idr_ld_dt_parsed desc
            , case clm_adjsmt_type_cd
                when '2' then 1
                when '1' then 2
                when '0' then 3
                else 4
              end
            , cur_clm_uniq_id desc
      ) as row_num
from normalized_data
