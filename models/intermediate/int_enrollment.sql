/*
  Converts member-month grain enrollment to contiguous date spans when
  member_months_enrollment is true.

  Outside the cms_alr_connector path, each enrollment row's MBI is replaced
  with the beneficiary's current MBI from CCLF9 (CCLF IP v43 5.1.1) before
  member months are rolled up, so months delivered under a previous MBI join
  the same person and span. The cms_alr_connector path applies CCLF9 downstream
  in int_eligibility_member_months_combined.
*/

with enrollment as (

    {% if var('cms_alr_connector', false) %}
    select *
    from {{ ref('stg_enrollment') }}
    {% else %}
    select
          coalesce(beneficiary_xref.crnt_num, stg_enrollment.current_bene_mbi_id) as current_bene_mbi_id
        , stg_enrollment.enrollment_start_date
        , stg_enrollment.enrollment_end_date
        , stg_enrollment.bene_member_month
    from {{ ref('stg_enrollment') }} as stg_enrollment
    left join {{ ref('int_beneficiary_xref_deduped') }} as beneficiary_xref
        on stg_enrollment.current_bene_mbi_id = beneficiary_xref.prvs_num
    {% endif %}

)

{% if var('cms_alr_connector', false) %}

select *
from enrollment

{% elif var('member_months_enrollment', False) == false -%}

select
      current_bene_mbi_id
    , enrollment_start_date
    , enrollment_end_date
from enrollment

{% else -%}

, distinct_months as (

    select distinct
          current_bene_mbi_id
        , cast(bene_member_month as date) as bene_member_month
    from enrollment

)

, months_with_lag as (

    select
          current_bene_mbi_id
        , bene_member_month
        , lag(bene_member_month) over (
            partition by current_bene_mbi_id
            order by bene_member_month
          ) as lag_enrollment
    from distinct_months

)

, grouped_months as (

    select
          current_bene_mbi_id
        , bene_member_month
        , sum(
            case
                when {{ datediff('lag_enrollment', 'bene_member_month', 'month') }} > 1 then 1
                else 0
            end
          ) over (
            partition by current_bene_mbi_id
            order by bene_member_month
            rows between unbounded preceding and current row
          ) as row_group
    from months_with_lag

)

select
      current_bene_mbi_id
    , min(bene_member_month) as enrollment_start_date
    , {{ last_day('max(bene_member_month)', 'month') }} as enrollment_end_date
from grouped_months
group by
      current_bene_mbi_id
    , row_group

{%- endif %}
