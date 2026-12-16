{#-
    Adds dual_status_code to each eligibility span, from CCLF8
    BENE_DUAL_STUS_CD (IP v43 Table 21). Both branches of eligibility.sql
    use the same rule; see the README's eligibility sections.

    1. Ignore deliveries whose raw code is blank (null, empty or spaces).
    2. Of the rest, take the latest delivery on or before the span's last
       month. If there is none, take the earliest later delivery. A span
       with no end date takes the latest delivery.
    3. Only then map 'NA' (no Medicaid) to null, because Tuva accepts only
       the numeric codes.

    Steps 2 and 3 must stay in this order. Choosing among codes that are
    already mapped would skip a later 'NA' and revive an earlier dual code.

    Uses a linear O(S_distinct + D) timeline pass instead of an S x D join
    against every monthly CCLF8 delivery.

    Arguments:
        spans            CTE or relation with current_bene_mbi_id, the
                         span_keys and end_date_column.
        demographics     CTE or relation with one CCLF8 row per
                         current_bene_mbi_id and coverage_month (the month of
                         the delivery's file date) and bene_dual_stus_cd.
        span_keys        columns that identify one span in `spans`.
        end_date_column  the span's last day.

    Returns a select of every column of `spans` plus dual_status_code and
    dual_status_delivery_rank (always 1). A beneficiary with no non-blank
    code in any delivery gets null.
-#}

{%- macro select_span_dual_status_code(spans, demographics, span_keys, end_date_column='enrollment_end_date') -%}

{%- set last_month -%}
    {{ medicare_cclf_connector.date_from_parts(
        'year(coalesce(spans.' ~ end_date_column ~ ', cast(\'9999-12-31\' as date)))',
        'month(coalesce(spans.' ~ end_date_column ~ ', cast(\'9999-12-31\' as date)))',
        1
    ) }}
{%- endset -%}

select
      spans.*
    , cast(nullif(nullif(trim(matched_delivery.bene_dual_stus_cd), ''), 'NA') as {{ dbt.type_string() }}) as dual_status_code
    , cast(1 as {{ dbt.type_int() }}) as dual_status_delivery_rank
from {{ spans }} as spans
left join (
    select
          current_bene_mbi_id
        , event_month as span_last_month
        , coalesce(prev_delivery_month, next_delivery_month) as matched_coverage_month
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
        from (
            select
                  current_bene_mbi_id
                , coverage_month as event_month
                , 0 as is_span
            from {{ demographics }}
            where nullif(trim(bene_dual_stus_cd), '') is not null
              and coverage_month is not null
            union all
            select distinct
                  spans.current_bene_mbi_id
                , {{ last_month }} as event_month
                , 1 as is_span
            from {{ spans }} as spans
        ) as timeline
    ) as resolved_timeline
    where is_span = 1
) as resolved_months
    on spans.current_bene_mbi_id = resolved_months.current_bene_mbi_id
   and {{ last_month }} = resolved_months.span_last_month
left join (
    select
          current_bene_mbi_id
        , coverage_month
        , bene_dual_stus_cd
    from {{ demographics }}
    where nullif(trim(bene_dual_stus_cd), '') is not null
) as matched_delivery
    on resolved_months.current_bene_mbi_id = matched_delivery.current_bene_mbi_id
   and resolved_months.matched_coverage_month = matched_delivery.coverage_month

{%- endmacro -%}
