{% if var('cms_alr_connector', false) %}

with member_months_with_lags as (

    select
          member_months.*
        , lag(coverage_month) over (
            partition by current_bene_mbi_id
            order by coverage_month
          ) as lag_enrollment
        , lag(eligibility_flag) over (
            partition by current_bene_mbi_id
            order by coverage_month
          ) as lag_eligibility_flag
        , lag(data_sharing_flag) over (
            partition by current_bene_mbi_id
            order by coverage_month
          ) as lag_data_sharing_flag
    from {{ ref('int_eligibility_member_months_combined') }} as member_months

)

, grouped_months as (

    select
          member_months_with_lags.*
        , sum(
            case
                when {{ datediff('lag_enrollment', 'coverage_month', 'month') }} > 1 then 1
                when coalesce(eligibility_flag, 0) != coalesce(lag_eligibility_flag, 0) then 1
                when coalesce(data_sharing_flag, 0) != coalesce(lag_data_sharing_flag, 0) then 1
                else 0
            end
          ) over (
            partition by current_bene_mbi_id
            order by coverage_month
            rows between unbounded preceding and current row
          ) as row_group
    from member_months_with_lags

)

, span_records as (

    select
          grouped_months.*
        , min(coverage_month) over (
            partition by current_bene_mbi_id, eligibility_flag, data_sharing_flag, row_group
          ) as span_start_date
        , max(coverage_month) over (
            partition by current_bene_mbi_id, eligibility_flag, data_sharing_flag, row_group
          ) as span_last_month
        , row_number() over (
            partition by current_bene_mbi_id, eligibility_flag, data_sharing_flag, row_group
            order by
                  coverage_month desc
                , coalesce(enrollment_file_date, demographics_file_date) desc
          ) as span_row_num
    from grouped_months

)

, latest_span_record as (

    select
          span_records.*
        , span_start_date as span_enrollment_start_date
        , {{ last_day('span_last_month', 'month') }} as span_enrollment_end_date
    from span_records
    where span_row_num = 1

)

/*
    dual_status_code comes from CCLF8 BENE_DUAL_STUS_CD only (ALR BENE_PSNYRS_DUAL
    is dual person-years, published separately as x_dual_person_years).
*/
, cclf8_dual_status as (

    select
          current_bene_mbi_id
        , coverage_month
        , bene_dual_stus_cd
    from {{ ref('int_beneficiary_demographics_deduped') }}

)

, span_with_dual_status as (

    {{ select_span_dual_status_code(
        spans='latest_span_record',
        demographics='cclf8_dual_status',
        span_keys=['current_bene_mbi_id', 'eligibility_flag', 'data_sharing_flag', 'row_group'],
        end_date_column='span_enrollment_end_date'
    ) }}

)

select
      cast(current_bene_mbi_id as {{ dbt.type_string() }}) as person_id
    , cast(current_bene_mbi_id as {{ dbt.type_string() }}) as member_id
    , cast(null as {{ dbt.type_string() }}) as subscriber_id
    , coalesce(
        {{ map_medicare_sex_code('enrollment_bene_sex_cd') }},
        {{ map_medicare_sex_code('demographics_bene_sex_cd') }}
      ) as sex
    , coalesce(
        {{ map_medicare_race_code('enrollment_bene_race_cd') }},
        {{ map_medicare_race_code('demographics_bene_race_cd') }}
      ) as race
    , coalesce(cast(bene_birth_date as date), cast(bene_dob as date)) as birth_date
    , coalesce(cast(bene_death_date as date), cast(bene_death_dt as date)) as death_date
    , cast(case when coalesce(bene_death_date, bene_death_dt) is null then 0 else 1 end as integer) as death_flag
    , {{ extract_year('span_enrollment_start_date') }} as reference_year
    , cast(span_enrollment_start_date as date) as enrollment_start_date
    , case
        when span_enrollment_end_date >= cast({{ dbt.current_timestamp() }} as date)
        then {{ last_day(dbt.current_timestamp(), 'month') }}
        when span_enrollment_end_date is null then {{ last_day(dbt.current_timestamp(), 'month') }}
        else cast(span_enrollment_end_date as date)
      end as enrollment_end_date
    , cast('medicare' as {{ dbt.type_string() }}) as payer
    , cast('medicare' as {{ dbt.type_string() }}) as payer_type
    , cast('medicare' as {{ dbt.type_string() }}) as {{ quote_column('plan') }}
    , cast(bene_orgnl_entlmt_rsn_cd as {{ dbt.type_string() }}) as original_reason_entitlement_code
    , dual_status_code
    , cast(bene_mdcr_stus_cd as {{ dbt.type_string() }}) as medicare_status_code
    , cast(null as {{ dbt.type_string() }}) as enrollment_status
    , cast(null as integer) as hospice_flag
    , cast(null as integer) as institutional_snp_flag
    , {{ try_to_cast_int('lti_status') }} as long_term_institutional_flag
    , cast(null as integer) as medicaid_indicator
    , cast(null as {{ dbt.type_string() }}) as part_d_raf_type
    , cast(null as integer) as low_income_subsidy_indicator
    , cast(null as {{ dbt.type_string() }}) as metal_level
    , cast(null as integer) as csr_indicator
    , cast(null as integer) as enrollment_duration_months
    , cast(null as integer) as esrd_status
    , cast(null as integer) as transplant_duration_months
    , cast(null as {{ dbt.type_string() }}) as group_id
    , cast(null as {{ dbt.type_string() }}) as group_name
    , cast(bene_entlmt_buyin_ind as {{ dbt.type_string() }}) as medicare_entitlement_buyin_indicator
    , cast(null as {{ dbt.type_string() }}) as name_suffix
    , cast(coalesce(bene_first_name, bene_1st_name) as {{ dbt.type_string() }}) as first_name
    , cast(bene_midl_name as {{ dbt.type_string() }}) as middle_name
    , cast(coalesce(bene_last_name, demographics_bene_last_name) as {{ dbt.type_string() }}) as last_name
    , cast(null as {{ dbt.type_string() }}) as social_security_number
    , cast('self' as {{ dbt.type_string() }}) as subscriber_relation
    , {{ dbt.concat(
        [
            "bene_line_1_adr",
            "bene_line_2_adr",
            "bene_line_3_adr",
            "bene_line_4_adr",
            "bene_line_5_adr",
            "bene_line_6_adr"
        ]
      ) }} as address
    , cast(coalesce(geo_zip_plc_name, geo_ssa_cnty_cd_name) as {{ dbt.type_string() }}) as city
    , cast(coalesce(geo_usps_state_cd, geo_ssa_state_name) as {{ dbt.type_string() }}) as state
    , {{ dbt.concat(["geo_zip5_cd", "geo_zip4_cd"]) }} as zip_code
    , cast(null as {{ dbt.type_string() }}) as phone
    , cast(null as {{ dbt.type_string() }}) as email
    , cast(null as {{ dbt.type_string() }}) as ethnicity
    , cast('medicare' as {{ dbt.type_string() }}) as data_source
    , cast(coalesce(enrollment_file_name, demographics_file_name) as {{ dbt.type_string() }}) as file_name
    , cast(coalesce(enrollment_file_date, demographics_file_date) as date) as file_date
    , cast(coalesce(enrollment_file_date, demographics_file_date) as {{ dbt.type_timestamp() }}) as ingest_datetime
    , cast(eligibility_flag as integer) as eligibility_flag
    , cast(data_sharing_flag as integer) as data_sharing_flag
    , cast(case
        when inferred_eligibility_flag = 1 then 'medicare cclf (extended from alr)'
        when eligibility_flag = 1 and data_sharing_flag = 1 then 'cms alr connector + medicare cclf'
        when eligibility_flag = 1 then 'cms alr connector'
        else 'medicare cclf'
      end as {{ dbt.type_string() }}) as x_file_type
    , cast(eligibility_flag as integer) as x_eligibility_indicator
    , cast(data_sharing_flag as integer) as x_data_sharing_indicator
    , cast(case
        when inferred_eligibility_flag = 1 then 'cclf_extended_from_alr'
        when eligibility_flag = 1 and data_sharing_flag = 1 then 'alr_and_cclf'
        when eligibility_flag = 1 then 'alr_only'
        else 'cclf_data_sharing_only'
      end as {{ dbt.type_string() }}) as x_eligibility_source
    /* ALR BENE_PSNYRS_DUAL from the span's last month, when that month has an ALR row */
    , {{ try_to_cast_fraction('bene_psnyrs_dual') }} as x_dual_person_years
from span_with_dual_status

{% else %}

/* Narrow projection of CCLF8 used for timeline resolution and dual status lookup. */
with cclf8_deliveries as (

    select
          current_bene_mbi_id
        , coverage_month
        , bene_dual_stus_cd
        , bene_death_dt
        , file_date
    from {{ ref('int_beneficiary_demographics_deduped') }}

)

/* prep address details for concat */
, demographics as (

    select
          current_bene_mbi_id
        , bene_dob
        , bene_sex_cd
        , bene_race_cd
        , bene_mdcr_stus_cd
        , bene_1st_name
        , bene_midl_name
        , bene_last_name
        , bene_orgnl_entlmt_rsn_cd
        , nullif(trim(bene_entlmt_buyin_ind), '') as bene_entlmt_buyin_ind
        , bene_line_1_adr
        {%- for i in range(2, 7) %}
        , case
            when bene_line_{{ i }}_adr is null then ''
            else cast({{ dbt.concat(["', '", "bene_line_" ~ i ~ "_adr"]) }} as {{ dbt.type_string() }})
          end as bene_line_{{ i }}_adr
        {%- endfor %}
        , geo_zip_plc_name
        , geo_usps_state_cd
        , geo_zip5_cd
        , case
            when geo_zip4_cd is null then ''
            else cast({{ dbt.concat(["'-'", "geo_zip4_cd"]) }} as {{ dbt.type_string() }})
          end as geo_zip4_cd
        , coverage_month
        , file_name
        , file_date
    from {{ ref('int_beneficiary_demographics_deduped') }}

)

/* Dedupe overlapping start-date spans up front before resolving CCLF8 snapshots. */
, enrollment as (

    select
          current_bene_mbi_id
        , enrollment_start_date
        , enrollment_end_date
        , {{ date_from_parts(
            "year(coalesce(enrollment_end_date, cast('9999-12-31' as date)))",
            "month(coalesce(enrollment_end_date, cast('9999-12-31' as date)))",
            1
          ) }} as span_last_month
    from (
        select
              current_bene_mbi_id
            , cast(enrollment_start_date as date) as enrollment_start_date
            , cast(enrollment_end_date as date) as enrollment_end_date
            , row_number() over (
                partition by current_bene_mbi_id, cast(enrollment_start_date as date)
                order by cast(enrollment_end_date as date) desc
              ) as row_num
        from {{ ref('int_enrollment') }}
    ) as ranked_enrollment
    where row_num = 1

)

/*
    Resolve BOTH the nearest CCLF8 snapshot month and the nearest non-blank
    BENE_DUAL_STUS_CD delivery month for every distinct (beneficiary, span_last_month)
    in a single linear O(S_distinct + D) timeline pass instead of two S x D joins:
    latest delivery <= span_last_month, else earliest delivery > span_last_month.
*/
, cclf8_timeline as (

    select
          current_bene_mbi_id
        , coverage_month as event_month
        , 0 as is_span
        , case when nullif(trim(bene_dual_stus_cd), '') is not null then 1 else 0 end as has_dual
    from cclf8_deliveries
    where coverage_month is not null

    union all

    select distinct
          current_bene_mbi_id
        , span_last_month as event_month
        , 1 as is_span
        , 0 as has_dual
    from enrollment

)

, resolved_cclf8_months as (

    select
          current_bene_mbi_id
        , event_month as span_last_month
        , coalesce(prev_delivery_month, next_delivery_month) as demographics_coverage_month
        , coalesce(prev_dual_month, next_dual_month) as dual_status_coverage_month
    from (
        select
              current_bene_mbi_id
            , event_month
            , is_span
            , max(case when is_span = 0 then event_month end) over (
                partition by current_bene_mbi_id
                order by event_month asc, is_span asc
                rows between unbounded preceding and current row
              ) as prev_delivery_month
            , min(case when is_span = 0 then event_month end) over (
                partition by current_bene_mbi_id
                order by event_month desc, is_span desc
                rows between unbounded preceding and current row
              ) as next_delivery_month
            , max(case when is_span = 0 and has_dual = 1 then event_month end) over (
                partition by current_bene_mbi_id
                order by event_month asc, is_span asc
                rows between unbounded preceding and current row
              ) as prev_dual_month
            , min(case when is_span = 0 and has_dual = 1 then event_month end) over (
                partition by current_bene_mbi_id
                order by event_month desc, is_span desc
                rows between unbounded preceding and current row
              ) as next_dual_month
        from cclf8_timeline
    ) as timeline_windows
    where is_span = 1

)

/*
    A death is a fact about the person, not the month: carry BENE_DEATH_DT from
    the latest file that reports one to every eligibility row for the beneficiary.
*/
, death_dates as (

    select
          current_bene_mbi_id
        , bene_death_dt
    from (
        select
              current_bene_mbi_id
            , bene_death_dt
            , row_number() over (
                partition by current_bene_mbi_id
                order by file_date desc
              ) as death_rank
        from cclf8_deliveries
        where bene_death_dt is not null
    ) as ranked_deaths
    where death_rank = 1

)

select
      cast(enrollment.current_bene_mbi_id as {{ dbt.type_string() }}) as person_id
    , cast(enrollment.current_bene_mbi_id as {{ dbt.type_string() }}) as member_id
    , cast(null as {{ dbt.type_string() }}) as subscriber_id
    , {{ map_medicare_sex_code('demographics.bene_sex_cd') }} as sex
    , {{ map_medicare_race_code('demographics.bene_race_cd') }} as race
    , {{ try_to_cast_date('demographics.bene_dob', 'YYYY-MM-DD') }} as birth_date
    , {{ try_to_cast_date('death_dates.bene_death_dt', 'YYYY-MM-DD') }} as death_date
    , cast(case when death_dates.bene_death_dt is null then 0 else 1 end as integer) as death_flag
    , {{ extract_year('enrollment.enrollment_start_date') }} as reference_year
    , enrollment.enrollment_start_date
    , case
        when enrollment.enrollment_end_date >= cast({{ dbt.current_timestamp() }} as date)
        then {{ last_day(dbt.current_timestamp(), 'month') }}
        when enrollment.enrollment_end_date is null then {{ last_day(dbt.current_timestamp(), 'month') }}
        else enrollment.enrollment_end_date
      end as enrollment_end_date
    , 'medicare' as payer
    , 'medicare' as payer_type
    , 'medicare' as {{ quote_column('plan') }}
    , cast(demographics.bene_orgnl_entlmt_rsn_cd as {{ dbt.type_string() }}) as original_reason_entitlement_code
    , cast(nullif(nullif(trim(dual_demographics.bene_dual_stus_cd), ''), 'NA') as {{ dbt.type_string() }}) as dual_status_code
    , cast(demographics.bene_mdcr_stus_cd as {{ dbt.type_string() }}) as medicare_status_code
    , cast(null as {{ dbt.type_string() }}) as enrollment_status
    , cast(null as integer) as hospice_flag
    , cast(null as integer) as institutional_snp_flag
    , cast(null as integer) as long_term_institutional_flag
    , cast(null as integer) as medicaid_indicator
    , cast(null as {{ dbt.type_string() }}) as part_d_raf_type
    , cast(null as integer) as low_income_subsidy_indicator
    , cast(null as {{ dbt.type_string() }}) as metal_level
    , cast(null as integer) as csr_indicator
    , cast(null as integer) as enrollment_duration_months
    , cast(null as integer) as esrd_status
    , cast(null as integer) as transplant_duration_months
    , cast(null as {{ dbt.type_string() }}) as group_id
    , cast(null as {{ dbt.type_string() }}) as group_name
    , nullif(trim(cast(demographics.bene_entlmt_buyin_ind as {{ dbt.type_string() }})), '') as medicare_entitlement_buyin_indicator
    , cast(null as {{ dbt.type_string() }}) as name_suffix
    , cast(demographics.bene_1st_name as {{ dbt.type_string() }}) as first_name
    , cast(demographics.bene_midl_name as {{ dbt.type_string() }}) as middle_name
    , cast(demographics.bene_last_name as {{ dbt.type_string() }}) as last_name
    , cast(null as {{ dbt.type_string() }}) as social_security_number
    , cast('self' as {{ dbt.type_string() }}) as subscriber_relation
    , {{ dbt.concat(
        [
            "demographics.bene_line_1_adr",
            "demographics.bene_line_2_adr",
            "demographics.bene_line_3_adr",
            "demographics.bene_line_4_adr",
            "demographics.bene_line_5_adr",
            "demographics.bene_line_6_adr"
        ]
      ) }} as address
    , cast(demographics.geo_zip_plc_name as {{ dbt.type_string() }}) as city
    /* GEO_USPS_STATE_CD (IP v43 Table 21), not the numeric BENE_FIPS_STATE_CD */
    , nullif(trim(cast(demographics.geo_usps_state_cd as {{ dbt.type_string() }})), '') as state
    , {{ dbt.concat(["demographics.geo_zip5_cd", "demographics.geo_zip4_cd"]) }} as zip_code
    , cast(null as {{ dbt.type_string() }}) as phone
    , cast(null as {{ dbt.type_string() }}) as email
    , cast(null as {{ dbt.type_string() }}) as ethnicity
    , 'medicare' as data_source
    , cast(demographics.file_name as {{ dbt.type_string() }}) as file_name
    , cast(demographics.file_date as date) as file_date
    , cast(demographics.file_date as {{ dbt.type_timestamp() }}) as ingest_datetime
    , cast(1 as integer) as eligibility_flag
    , cast(1 as integer) as data_sharing_flag
    , 'medicare cclf' as x_file_type
    , cast(1 as integer) as x_eligibility_indicator
    , cast(1 as integer) as x_data_sharing_indicator
    , cast('cclf' as {{ dbt.type_string() }}) as x_eligibility_source
    /* ALR dual person-years; only the cms_alr_connector path has it */
    , cast(null as {{ fraction_type() }}) as x_dual_person_years
from enrollment
left join resolved_cclf8_months
    on enrollment.current_bene_mbi_id = resolved_cclf8_months.current_bene_mbi_id
   and enrollment.span_last_month = resolved_cclf8_months.span_last_month
left join demographics
    on demographics.current_bene_mbi_id = enrollment.current_bene_mbi_id
   and demographics.coverage_month = resolved_cclf8_months.demographics_coverage_month
left join cclf8_deliveries as dual_demographics
    on dual_demographics.current_bene_mbi_id = enrollment.current_bene_mbi_id
   and dual_demographics.coverage_month = resolved_cclf8_months.dual_status_coverage_month
left join death_dates
    on death_dates.current_bene_mbi_id = enrollment.current_bene_mbi_id

{% endif %}
