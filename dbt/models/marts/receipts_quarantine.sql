-- Rejected tickets with every failed rule, kept for the factory to fix.
select ticket_id, factory_code, supplier_code, source_file, dq_errors,
       raw_gross_kg, raw_tare_kg, raw_unit_price_vnd_per_kg, raw_weigh_in_at
from {{ ref('int_receipts_checked') }}
where dq_status = 'QUARANTINE'
