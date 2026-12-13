select
    {{ clean_text('factory_code') }} as factory_code,
    {{ clean_text('factory_name') }} as factory_name,
    {{ clean_text('province') }}     as province,
    {{ clean_text('region') }}       as region,
    try_cast(nullif(trim(capacity_tonnes_per_day), '') as integer) as capacity_tonnes_per_day
from {{ source('landing', 'factories') }}
qualify row_number() over (partition by factory_code order by filename desc) = 1
