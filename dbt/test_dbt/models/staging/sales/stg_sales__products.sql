{{
  config(
    materialized = 'view',
    )
}}

with source as (
    select * from {{ source('bronze', 'raw_products') }}        
),

renamed as (
    select 
        upper(trim(sku))::varchar(50) as product_sku,
        initcap(name)::varchar(100) as product_name,
        initcap(trim(type))::varchar(50) as product_type,
        price::int,
        case
            when price::int > 0 and price::int < 600 then 'Budget'
            when price::int >= 600 and price::int < 1100 then 'Mid-Range'
            else 'Premium'
        end as product_segment,
        description:: text
    from source 
)
select * from renamed