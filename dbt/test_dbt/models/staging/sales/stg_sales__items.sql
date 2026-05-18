
{{
  config(
    materialized = 'view',
    )
}}
with source as (
    select * from {{ source('bronze', 'raw_items') }}
),
renamed as (
    select 
        trim(id)::varchar as item_id,
        trim(order_id)::varchar as order_id,
        upper(trim(sku::varchar)) as product_sku
    from source
)
select * from renamed