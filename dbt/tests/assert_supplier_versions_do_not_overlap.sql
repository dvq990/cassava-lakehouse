-- Two versions of the same supplier must never be valid on the same day.
select a.supplier_code, a.valid_from, a.valid_to, b.valid_from as other_from
from {{ ref('dim_supplier') }} a
join {{ ref('dim_supplier') }} b
  on a.supplier_code = b.supplier_code
 and a.supplier_key <> b.supplier_key
 and a.valid_from <= b.valid_to
 and b.valid_from <= a.valid_to
