/*
    Keep the latest non-cancelled version of each Part D claim (CLM_ADJSMT_TYPE_CD:
    0 = Original, 1 = Cancellation, 2 = Adjustment), then dedupe to one row per
    (cur_clm_uniq_id, current_bene_mbi_id).
*/
with remove_dupes as (

    select *
    from (
        select
              cur_clm_uniq_id
            , bene_mbi_id
            , current_bene_mbi_id
            , clm_line_ndc_cd
            , clm_line_from_dt
            , prvdr_srvc_id_qlfyr_cd
            , clm_srvc_prvdr_gnrc_id_num
            , clm_line_srvc_unit_qty
            , clm_line_days_suply_qty
            , prvdr_prsbng_id_qlfyr_cd
            , clm_prsbng_prvdr_gnrc_id_num
            , clm_line_bene_pmt_amt
            , clm_line_rx_fill_num
            , file_name
            , file_date
            , row_number() over (
                partition by
                      cur_clm_uniq_id
                    , current_bene_mbi_id
                order by
                      file_date desc
                    , file_name desc
              ) as canonical_row_num
        from {{ ref('int_pharmacy_claim_adr') }}
        where row_num = 1
          and clm_adjsmt_type_cd <> '1'
    ) ranked
    where canonical_row_num = 1

)

select
      cur_clm_uniq_id as claim_id
    , 1 as claim_line_number
    , bene_mbi_id
    , current_bene_mbi_id
    , current_bene_mbi_id as person_id
    , current_bene_mbi_id as member_id
    , cast('medicare' as {{ dbt.type_string() }}) as payer
    , cast('medicare' as {{ dbt.type_string() }}) as {{ quote_column('plan') }}
    , case
        when prvdr_prsbng_id_qlfyr_cd in ('1', '01')
        then clm_prsbng_prvdr_gnrc_id_num
        else null
      end as prescribing_provider_npi
    , case
        when prvdr_srvc_id_qlfyr_cd in ('1', '01')
        then clm_srvc_prvdr_gnrc_id_num
        else null
      end as dispensing_provider_npi
    , {{ try_to_cast_date('clm_line_from_dt') }} as dispensing_date
    , clm_line_ndc_cd as ndc_code
    , {{ try_to_cast_numeric('clm_line_srvc_unit_qty') }} as quantity
    , {{ try_to_cast_int('clm_line_days_suply_qty') }} as days_supply
    , clm_line_rx_fill_num as refills
    , {{ try_to_cast_date('clm_line_from_dt') }} as paid_date
    , {{ try_to_cast_numeric('clm_line_bene_pmt_amt') }} as paid_amount
    , cast(null as {{ dbt.type_string() }}) as allowed_amount
    , cast(null as {{ dbt.type_string() }}) as charge_amount
    , cast(null as {{ dbt.type_string() }}) as coinsurance_amount
    , {{ try_to_cast_numeric('clm_line_bene_pmt_amt') }} as copayment_amount
    , cast(null as {{ dbt.type_string() }}) as deductible_amount
    , 1 as in_network_flag
    , cast('medicare cclf' as {{ dbt.type_string() }}) as data_source
    , file_name
    , file_date
    , file_date as ingest_datetime
from remove_dupes
