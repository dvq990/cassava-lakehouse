-- Grain: one weighbridge ticket (latest valid version).
with valid as (
    select * from {{ ref('int_receipts_checked') }}
    where dq_status <> 'QUARANTINE'
    qualify row_number() over (partition by ticket_id order by updated_at desc, source_file desc) = 1
)

select
    v.ticket_id,
    cast(strftime(v.receipt_date, '%Y%m%d') as integer) as date_key,
    coalesce(f.factory_key, '-1')  as factory_key,
    coalesce(s.supplier_key, '-1') as supplier_key,
    v.truck_plate,
    v.weigh_in_at,
    v.weigh_out_at,
    v.weigh_minutes,
    v.net_weight_kg,
    v.payable_weight_kg,
    v.impurity_pct,
    v.starch_content_pct,
    v.unit_price_vnd_per_kg,
    v.price_at_30pct_starch,
    v.amount_vnd,
    v.dq_status,
    v.dq_warnings,
    v.dq_tags
from valid v
left join {{ ref('dim_factory') }} f
    on v.factory_code = f.factory_code
left join {{ ref('dim_supplier') }} s
    on v.supplier_code = s.supplier_code
   and v.receipt_date between s.valid_from and s.valid_to
