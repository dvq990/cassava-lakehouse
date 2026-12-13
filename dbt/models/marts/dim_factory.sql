select md5(factory_code) as factory_key, factory_code, factory_name, province, region, capacity_tonnes_per_day
from {{ ref('stg_factories') }}
union all
select '-1', 'UNKNOWN', 'Unknown factory', null, null, null
