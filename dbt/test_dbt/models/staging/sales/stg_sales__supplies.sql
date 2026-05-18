{{
  config(
    materialized = 'view',
    )
}}

with source as (
    select * from {{ source('bronze', 'raw_supplies') }}
),

renamed as (
    select 
        upper(id)::varchar(50) as supply_id,
        initcap(trim(name)) as item_name,
        trim(cost)::int item_cost,
        case
            when cost::int > 0 and cost::int < 50 then 'Cheap'
            when cost::int >=50 and cost::int < 150 then 'Moderate'
            else 'Expensive'
        end as price_tier,
        perishable::boolean as perishable,
        upper(trim(sku))::varchar(50) as product_sku
    from source
)

select * from renamed