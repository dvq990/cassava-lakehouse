-- Same supplier, same day, two or more factories: how far apart were the prices paid?
-- Prices compared at 30% starch, weighted by payable weight.
{% set threshold = var('price_spread_alert_pct', 5) %}

with per_factory as (
    select
        f.date_key,
        s.supplier_code,
        d.factory_code,
        sum(f.price_at_30pct_starch * f.payable_weight_kg) / sum(f.payable_weight_kg) as p,
        sum(f.payable_weight_kg) as kg
    from {{ ref('fct_cassava_receipt') }} f
    join {{ ref('dim_supplier') }} s on f.supplier_key = s.supplier_key
    join {{ ref('dim_factory') }} d on f.factory_key = d.factory_key
    where f.supplier_key <> '-1'
    group by all
)

select
    date_key,
    supplier_code,
    count(distinct factory_code)          as n_factories,
    round(min(p), 0)                      as min_price_vnd_per_kg,
    round(max(p), 0)                      as max_price_vnd_per_kg,
    arg_min(factory_code, p)              as cheapest_factory,
    arg_max(factory_code, p)              as dearest_factory,
    round(sum(kg) / 1000, 1)              as tonnes,
    round((max(p) - min(p)) / min(p) * 100, 2) as spread_pct,
    round((max(p) - min(p)) / min(p) * 100, 2) > {{ threshold }} as is_alert
from per_factory
group by date_key, supplier_code
having count(distinct factory_code) >= 2
