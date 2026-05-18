{% test column_match(
    model,
    compare_model,
    key_column,
    source_column,
    target_column
) %}

select
    s.{{ key_column }},
    s.{{ source_column }} as source_value,
    t.{{ target_column }} as target_value

from {{ model }} s
join {{ compare_model }} t
    on s.{{ key_column }} = t.{{ key_column }}

where s.{{ source_column }} != t.{{ target_column }}

{% endtest %}