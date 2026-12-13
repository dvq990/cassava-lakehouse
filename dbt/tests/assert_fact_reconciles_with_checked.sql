-- Payable weight in the fact must equal the latest valid version of every ticket upstream.
with upstream as (
    select sum(payable_weight_kg) as kg from (
        select * from {{ ref('int_receipts_checked') }}
        where dq_status <> 'QUARANTINE'
        qualify row_number() over (partition by ticket_id order by updated_at desc, source_file desc) = 1
    )
),
fact as (select sum(payable_weight_kg) as kg from {{ ref('fct_cassava_receipt') }})
select upstream.kg as upstream_kg, fact.kg as fact_kg
from upstream, fact
where abs(upstream.kg - fact.kg) > 0.01
