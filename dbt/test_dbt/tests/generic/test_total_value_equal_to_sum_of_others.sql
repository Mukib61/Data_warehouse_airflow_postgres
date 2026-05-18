{% test total_value_equal_to_sum_of_others(model, col_1, col_2, col_3) %}

with validation as (

    select
        {{ col_1 }} as subtotal,
        {{ col_2 }} as tax_paid,
        {{ col_3 }} as order_total
    from {{ model }}

),

validation_errors as (

    select
        subtotal

    from validation
    -- if this is true, then theres a missmatch in the calculation !
    where subtotal + tax_paid != order_total

)

select *
from validation_errors

{% endtest %}