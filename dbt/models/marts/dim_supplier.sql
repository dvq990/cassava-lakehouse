-- SCD Type 2 built from the history of supplier snapshots.
-- A new version starts only when tier, region or name actually changes.
with snaps as (
    select *, md5(concat_ws('|', supplier_name, sourcing_region, tier)) as attr_hash
    from {{ ref('stg_supplier_snapshots') }}
),

changes as (
    select
        *,
        lag(attr_hash) over (partition by supplier_code order by snapshot_date) as prev_hash,
        row_number() over (partition by supplier_code order by snapshot_date) as rn
    from snaps
    qualify prev_hash is null or prev_hash <> attr_hash
),

versions as (
    select
        supplier_code, supplier_name, sourcing_region, tier,
        -- the first version also covers receipts from before the first snapshot
        case when rn = 1 then date '1900-01-01' else snapshot_date end as valid_from,
        coalesce(
            cast(lead(snapshot_date) over (partition by supplier_code order by snapshot_date) - interval 1 day as date),
            date '9999-12-31'
        ) as valid_to,
        snapshot_date as source_snapshot_date
    from changes
)

select
    md5(concat_ws('|', supplier_code, valid_from)) as supplier_key,
    supplier_code, supplier_name, sourcing_region, tier, valid_from, valid_to,
    valid_to = date '9999-12-31' as is_current,
    source_snapshot_date
from versions
union all
select '-1', 'UNKNOWN', 'Unknown supplier', null, null, date '1900-01-01', date '9999-12-31', true, null
