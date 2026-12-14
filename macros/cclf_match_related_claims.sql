{#-
    Shared ADR (Adjustment/Deletion/Replacement) related-claim cancellation
    matching engine for Part A institutional (CCLF1), Part B physician (CCLF5),
    and Part B DME (CCLF6) claims (CCLF IP v43 5.1 to 5.3).

    Emits CTEs ending in `cancellation_matching`, which carries every column of
    `input_cte` plus `match_pmt_amt` (numeric) and `final_action_flag` (1 when
    an original or adjustment is left unmatched by cancellations, else 0).

    Matching rule:
      - Cancellations ('1') pair only with originals ('0') or adjustments ('2')
        of equal `payment_col` within `related_key_cols`.
      - Equal-amount originals are always eligible partners and are taken first
        in age order (CLM_EFCTV_DT, file_date, CUR_CLM_UNIQ_ID asc; nulls first).
      - Leftover cancellations pair with equal-amount adjustments that strictly
        precede them (earlier CLM_EFCTV_DT, or earlier file_date when effective
        dates are equal or missing).
      - Only partitions where cancellations outnumber originals enter the
        leftover-adjustment join and running-slack calculation, using an
        equi-join + conditional aggregation so engines use a hash join rather
        than a nested-loop range join.
-#}

{%- macro cclf_match_related_claims(input_cte, related_key_cols, version_key_cols, payment_col) -%}

{%- set related_cols_sql = related_key_cols | join(', ') -%}
{%- set version_key_parts = [] -%}
{%- for col in version_key_cols -%}
    {%- if not loop.first -%}
        {%- do version_key_parts.append("'|'") -%}
    {%- endif -%}
    {%- do version_key_parts.append("coalesce(cast(" ~ col ~ " as " ~ dbt.type_string() ~ "), '')") -%}
{%- endfor -%}

matching_input as (

    select
          *
        , {{ medicare_cclf_connector.try_to_cast_numeric(payment_col) }} as match_pmt_amt
        , case
            when clm_adjsmt_type_cd = '1' then 'cancellation'
            when clm_adjsmt_type_cd = '0' then 'original'
            else 'adjustment'
          end as match_role
        , {{ medicare_cclf_connector.try_to_cast_date('clm_efctv_dt') }} as match_efctv_dt
        , {{ dbt.concat(version_key_parts) }} as match_version_key
    from {{ input_cte }}

)

, match_sequences as (

    select
          *
        , sum(case when match_role = 'cancellation' then 1 else 0 end) over (
            partition by {{ related_cols_sql }}, match_pmt_amt
          ) as cancellations_at_amount
        , sum(case when match_role = 'original' then 1 else 0 end) over (
            partition by {{ related_cols_sql }}, match_pmt_amt
          ) as originals_at_amount
        , row_number() over (
            partition by {{ related_cols_sql }}, match_pmt_amt, match_role
            order by
                  case when match_efctv_dt is null then 0 else 1 end
                , match_efctv_dt
                , case when file_date is null then 0 else 1 end
                , file_date
                , cur_clm_uniq_id
          ) as role_seq
    from matching_input

)

, leftover_cancellations as (

    select
        {%- for col in related_key_cols %}
          cancellations.{{ col }},
        {%- endfor %}
          cancellations.match_pmt_amt
        , cancellations.match_version_key
        , cancellations.role_seq - cancellations.originals_at_amount as leftover_seq
        , count(case
            when adjustments.match_version_key is not null
             and (
                   (
                       adjustments.match_efctv_dt is not null
                   and cancellations.match_efctv_dt is not null
                   and adjustments.match_efctv_dt < cancellations.match_efctv_dt
                   )
                   or (
                       (
                           adjustments.match_efctv_dt is null
                        or cancellations.match_efctv_dt is null
                        or adjustments.match_efctv_dt = cancellations.match_efctv_dt
                       )
                   and adjustments.file_date < cancellations.file_date
                   )
                 )
            then 1
          end) as eligible_adjustments
    from match_sequences as cancellations
    left join (
        select
            {%- for col in related_key_cols %}
              {{ col }},
            {%- endfor %}
              match_pmt_amt
            , match_version_key
            , match_efctv_dt
            , file_date
        from match_sequences
        where match_role = 'adjustment'
          and cancellations_at_amount > originals_at_amount
    ) as adjustments
        on {% for col in related_key_cols %}cancellations.{{ col }} = adjustments.{{ col }} and {% endfor %}
           cancellations.match_pmt_amt = adjustments.match_pmt_amt
    where cancellations.match_role = 'cancellation'
      and cancellations.role_seq > cancellations.originals_at_amount
    group by
        {%- for col in related_key_cols %}
          cancellations.{{ col }},
        {%- endfor %}
          cancellations.match_pmt_amt
        , cancellations.match_version_key
        , cancellations.role_seq - cancellations.originals_at_amount

)

, leftover_min_slack as (

    select
        {%- for col in related_key_cols %}
          {{ col }},
        {%- endfor %}
          match_pmt_amt
        , leftover_seq
        , min(eligible_adjustments - leftover_seq) over (
            partition by {{ related_cols_sql }}, match_pmt_amt
            order by leftover_seq
            rows between unbounded preceding and current row
          ) as min_leftover_slack
    from leftover_cancellations

)

, leftover_summary as (

    select
        {%- for col in related_key_cols %}
          {{ col }},
        {%- endfor %}
          match_pmt_amt
        , max(
            leftover_seq + case when min_leftover_slack < 0 then min_leftover_slack else 0 end
          ) as adjustments_cancelled
    from leftover_min_slack
    group by {{ related_cols_sql }}, match_pmt_amt
    having max(
        leftover_seq + case when min_leftover_slack < 0 then min_leftover_slack else 0 end
    ) > 0

)

, cancellation_matching as (

    select
          match_sequences.*
        , case
            when match_sequences.match_role = 'original'
             and match_sequences.role_seq > match_sequences.cancellations_at_amount
              then 1
            when match_sequences.match_role = 'adjustment'
             and match_sequences.role_seq > coalesce(leftover_summary.adjustments_cancelled, 0)
              then 1
            else 0
          end as final_action_flag
    from match_sequences
    left join leftover_summary
        on {% for col in related_key_cols %}match_sequences.{{ col }} = leftover_summary.{{ col }} and {% endfor %}
           match_sequences.match_pmt_amt = leftover_summary.match_pmt_amt

)

{%- endmacro -%}
