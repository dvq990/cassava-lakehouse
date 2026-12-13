-- Grain: one production batch.
with valid as (
    select * from {{ ref('int_starch_batches_checked') }}
    where dq_status = 'PASS'
)

select
    v.batch_id,
    cast(strftime(v.production_date, '%Y%m%d') as integer) as date_key,
    coalesce(f.factory_key, '-1') as factory_key,
    v.ph, v.moisture_pct, v.whiteness_pct, v.fineness_pct,
    len(v.dq_tags) > 0 as is_off_spec,
    v.dq_tags as off_spec_reasons
from valid v
left join {{ ref('dim_factory') }} f on v.factory_code = f.factory_code
