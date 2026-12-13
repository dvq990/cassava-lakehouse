-- A ticket corrected later (newer updated_at) must appear in the fact with its corrected price.
with latest as (
    select ticket_id, unit_price_vnd_per_kg
    from {{ ref('stg_weigh_tickets') }}
    where ticket_id is not null
    qualify row_number() over (partition by ticket_id order by updated_at desc, source_file desc) = 1
)
select f.ticket_id, f.unit_price_vnd_per_kg as fact_price, l.unit_price_vnd_per_kg as latest_price
from {{ ref('fct_cassava_receipt') }} f
join latest l using (ticket_id)
where f.unit_price_vnd_per_kg <> l.unit_price_vnd_per_kg
