-- Typed weighbridge tickets. Exact duplicates (double scrape, re-sent file) are dropped here;
-- the latest version per ticket is chosen later, after the quality checks.
{% set cols = ['ticket_id', 'factory_code', 'supplier_code', 'truck_plate', 'weigh_in_at', 'weigh_out_at',
               'gross_kg', 'tare_kg', 'impurity_pct', 'starch_content_pct', 'unit_price_vnd_per_kg', 'updated_at'] %}

with src as (
    select *, {{ row_hash(cols) }} as row_hash
    from {{ source('landing', 'weigh_tickets') }}
),

deduped as (
    select * from src
    qualify row_number() over (partition by row_hash order by filename) = 1
)

select
    {{ clean_text('ticket_id') }}             as ticket_id,
    {{ clean_text('factory_code') }}          as factory_code,
    {{ clean_text('supplier_code') }}         as supplier_code,
    {{ clean_text('truck_plate') }}           as truck_plate,
    {{ to_ts('weigh_in_at') }}                as weigh_in_at,
    {{ to_ts('weigh_out_at') }}               as weigh_out_at,
    {{ to_num('gross_kg') }}                  as gross_kg,
    {{ to_num('tare_kg') }}                   as tare_kg,
    {{ to_num('impurity_pct') }}              as impurity_pct,
    {{ to_num('starch_content_pct') }}        as starch_content_pct,
    {{ to_num('unit_price_vnd_per_kg') }}     as unit_price_vnd_per_kg,
    {{ to_ts('updated_at') }}                 as updated_at,
    weigh_in_at  as raw_weigh_in_at,
    weigh_out_at as raw_weigh_out_at,
    gross_kg     as raw_gross_kg,
    tare_kg      as raw_tare_kg,
    impurity_pct as raw_impurity_pct,
    starch_content_pct    as raw_starch_content_pct,
    unit_price_vnd_per_kg as raw_unit_price_vnd_per_kg,
    updated_at   as raw_updated_at,
    filename     as source_file,
    row_hash
from deduped
