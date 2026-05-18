{{
  config(
    materialized = 'view',
    )
}}
with source as (
    select 
    *
    from {{ source('bronze', 'raw_customers') }}

),
renamed as (
    select 
    trim(id)::text as customer_id,
    trim(split_part(name,' ',1))::varchar(50) as first_name,
    trim(split_part(name,' ',2))::varchar(50) as last_name,
    trim(split_part(name,' ',3))::varchar(50) as suffix
    from source
)
select * from renamed