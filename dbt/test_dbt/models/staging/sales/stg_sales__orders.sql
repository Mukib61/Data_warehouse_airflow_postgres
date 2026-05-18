{{
  config(
    materialized = 'view',
    )
}}

with source as (
    select * from {{ source('bronze', 'raw_orders') }}
),

renamed as (
    select 
        trim(id)::varchar as order_id,
        trim(customer)::varchar  as customer_id,
        ordered_at::timestamp,
        trim(store_id)::varchar as store_id,
        trim(subtotal)::int as subtotal,
        trim(tax_paid)::int as tax_paid,
        trim(order_total)::int as order_total,
        case
            when subtotal::int  = 0 then 'pending'
            else 'delivered'
        end as order_status
    from source
)
select * from renamed