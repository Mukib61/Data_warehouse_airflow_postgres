{{
  config(
    materialized = 'view',
    )
}}

with source as (
    select * from {{ source('bronze', 'raw_stores') }}
),

renamed as (
    select 
        id::varchar(50) as store_id,
        initcap(trim(name))::varchar(50) as location,
        opened_at::date as opened_at,
        tax_rate::double precision as tax_rate
    from source
)

select * from renamed