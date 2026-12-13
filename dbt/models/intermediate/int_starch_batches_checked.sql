with b as (
    select * from {{ ref('stg_starch_batches') }}
),

enriched as (
    select b.*, f.region as factory_region
    from b
    left join {{ ref('stg_factories') }} f on b.factory_code = f.factory_code
),

checked as (
    select
        *,
        {{ reasons([
            "case when batch_id is null then 'missing:batch_id' end",
            missing('raw_ph', 'ph'),
            missing('raw_moisture_pct', 'moisture_pct'),
            invalid_type('raw_production_date', 'production_date', 'production_date'),
            invalid_type('raw_ph', 'ph', 'ph'),
            invalid_type('raw_moisture_pct', 'moisture_pct', 'moisture_pct'),
            invalid_type('raw_whiteness_pct', 'whiteness_pct', 'whiteness_pct'),
            invalid_type('raw_fineness_pct', 'fineness_pct', 'fineness_pct'),
            "case when factory_code is not null and factory_region is null then 'unknown_factory' end",
            "case when ph not between 0 and 14 then 'range:ph' end",
            "case when moisture_pct not between 0 and 100 then 'range:moisture_pct' end",
        ]) }} as dq_errors,
        -- Product specification: valid measurements, out-of-spec product -> tag, not quarantine.
        {{ reasons([
            "case when ph not between 5.0 and 7.0 then 'off_spec_ph' end",
            "case when moisture_pct > 13.0 then 'off_spec_moisture' end",
            "case when whiteness_pct < 90 then 'off_spec_whiteness' end",
            "case when fineness_pct < 95 then 'off_spec_fineness' end",
        ]) }} as dq_tags
    from enriched
)

select *, case when len(dq_errors) > 0 then 'QUARANTINE' else 'PASS' end as dq_status
from checked
