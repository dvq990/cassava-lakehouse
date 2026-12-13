{% set cols = ['batch_id', 'factory_code', 'production_date', 'ph', 'moisture_pct', 'whiteness_pct', 'fineness_pct'] %}

with src as (
    select *, {{ row_hash(cols) }} as row_hash
    from {{ source('landing', 'starch_batches') }}
    qualify row_number() over (partition by row_hash order by filename) = 1
)

select
    {{ clean_text('batch_id') }}       as batch_id,
    {{ clean_text('factory_code') }}   as factory_code,
    cast(try_strptime(nullif(trim(production_date), ''), '%Y-%m-%d') as date) as production_date,
    {{ to_num('ph') }}                 as ph,
    {{ to_num('moisture_pct') }}       as moisture_pct,
    {{ to_num('whiteness_pct') }}      as whiteness_pct,
    {{ to_num('fineness_pct') }}       as fineness_pct,
    production_date as raw_production_date,
    ph              as raw_ph,
    moisture_pct    as raw_moisture_pct,
    whiteness_pct   as raw_whiteness_pct,
    fineness_pct    as raw_fineness_pct,
    filename        as source_file,
    row_hash
from src
