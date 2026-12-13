-- One row per supplier per snapshot file; the snapshot date comes from the file name.
select
    {{ clean_text('supplier_code') }}   as supplier_code,
    {{ clean_text('supplier_name') }}   as supplier_name,
    {{ clean_text('sourcing_region') }} as sourcing_region,
    {{ clean_text('tier') }}            as tier,
    cast(regexp_extract(filename, 'suppliers_(\d{4}-\d{2}-\d{2})\.csv', 1) as date) as snapshot_date
from {{ source('landing', 'suppliers') }}
