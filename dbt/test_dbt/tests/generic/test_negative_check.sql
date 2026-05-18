{% test negative_check(model, col_name) %}

with cte as (
    select 
        {{ col_name }}
    from {{ model }}
        where {{ col_name }} < 0
)

select * from cte

{% endtest %}