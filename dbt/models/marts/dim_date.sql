with bounds as (
    select min(d) as lo, max(d) as hi
    from (
        select receipt_date as d from {{ ref('int_receipts_checked') }}
        union all
        select production_date from {{ ref('stg_starch_batches') }}
    )
    where d is not null
),

days as (
    select cast(unnest(generate_series(lo, hi, interval 1 day)) as date) as day from bounds
)

select
    cast(strftime(day, '%Y%m%d') as integer) as date_key,
    day as date,
    year(day) as year,
    quarter(day) as quarter,
    month(day) as month,
    weekofyear(day) as iso_week,
    dayname(day) as day_name,
    dayofweek(day) in (0, 6) as is_weekend,
    -- cassava crop year runs September to August
    case when month(day) >= 9 then year(day) || '/' || (year(day) + 1)
         else (year(day) - 1) || '/' || year(day) end as crop_year
from days
