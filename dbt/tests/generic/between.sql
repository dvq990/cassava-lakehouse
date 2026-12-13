{% test between(model, column_name, min_value, max_value) %}
-- Rows whose value falls outside [min_value, max_value]. NULLs are left to not_null tests.
select {{ column_name }}
from {{ model }}
where {{ column_name }} < {{ min_value }} or {{ column_name }} > {{ max_value }}
{% endtest %}
