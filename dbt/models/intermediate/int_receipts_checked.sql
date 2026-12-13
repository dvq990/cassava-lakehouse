-- Enrich every ticket, then run the quality rules.
--   dq_errors   -> the row is quarantined (bad data)
--   dq_warnings -> the row is kept but flagged (suspicious data)
--   dq_tags     -> valid data that is a business exception
with t as (
    select * from {{ ref('stg_weigh_tickets') }}
),

factories as (
    select factory_code, region as factory_region from {{ ref('stg_factories') }}
),

suppliers as (
    select distinct supplier_code from {{ ref('stg_supplier_snapshots') }}
),

enriched as (
    select
        t.*,
        f.factory_region,
        s.supplier_code is not null                                        as supplier_known,
        t.gross_kg - t.tare_kg                                             as net_weight_kg,
        round((t.gross_kg - t.tare_kg) * (1 - t.impurity_pct / 100), 1)    as payable_weight_kg,
        round(round((t.gross_kg - t.tare_kg) * (1 - t.impurity_pct / 100), 1) * t.unit_price_vnd_per_kg, 0) as amount_vnd,
        -- Roots with more starch cost more: compare prices at a common 30% starch content.
        round(t.unit_price_vnd_per_kg * 30 / t.starch_content_pct, 0)     as price_at_30pct_starch,
        cast(t.weigh_in_at as date)                                        as receipt_date,
        date_diff('minute', t.weigh_in_at, t.weigh_out_at)                 as weigh_minutes
    from t
    left join factories f on t.factory_code = f.factory_code
    left join suppliers s on t.supplier_code = s.supplier_code
),

checked as (
    select
        *,
        {{ reasons([
            "case when ticket_id is null then 'missing:ticket_id' end",
            "case when factory_code is null then 'missing:factory_code' end",
            "case when supplier_code is null then 'missing:supplier_code' end",
            missing('raw_gross_kg', 'gross_kg'),
            missing('raw_tare_kg', 'tare_kg'),
            missing('raw_weigh_in_at', 'weigh_in_at'),
            invalid_type('raw_gross_kg', 'gross_kg', 'gross_kg'),
            invalid_type('raw_tare_kg', 'tare_kg', 'tare_kg'),
            invalid_type('raw_impurity_pct', 'impurity_pct', 'impurity_pct'),
            invalid_type('raw_starch_content_pct', 'starch_content_pct', 'starch_content_pct'),
            invalid_type('raw_unit_price_vnd_per_kg', 'unit_price_vnd_per_kg', 'unit_price_vnd_per_kg'),
            invalid_type('raw_weigh_in_at', 'weigh_in_at', 'weigh_in_at'),
            invalid_type('raw_weigh_out_at', 'weigh_out_at', 'weigh_out_at'),
            "case when factory_code is not null and factory_region is null then 'unknown_factory' end",
            "case when net_weight_kg <= 0 then 'net_weight_not_positive' end",
            "case when weigh_out_at < weigh_in_at then 'weigh_out_before_in' end",
            "case when impurity_pct not between 0 and 40 then 'range:impurity_pct' end",
            "case when starch_content_pct not between 10 and 45 then 'range:starch_content_pct' end",
            "case when unit_price_vnd_per_kg not between 500 and 10000 then 'range:unit_price' end",
        ]) }} as dq_errors,
        {{ reasons([
            "case when supplier_code is not null and not supplier_known then 'unknown_supplier' end",
            "case when weigh_minutes > 480 then 'long_weighing' end",
        ]) }} as dq_warnings,
        {{ reasons([
            "case when starch_content_pct < 26 then 'low_starch_roots' end",
        ]) }} as dq_tags
    from enriched
)

select
    *,
    case
        when len(dq_errors) > 0 then 'QUARANTINE'
        when len(dq_warnings) > 0 then 'WARN'
        else 'PASS'
    end as dq_status
from checked
