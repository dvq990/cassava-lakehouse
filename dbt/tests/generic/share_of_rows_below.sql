{% test share_of_rows_below(model, compare_to, max_share) %}
-- Fails (one row) when this model holds more than max_share of the rows of compare_to.
with a as (select count(*) as n from {{ model }}),
     b as (select count(*) as n from {{ compare_to }})
select a.n as rows_here, b.n as rows_total
from a, b
where a.n > b.n * {{ max_share }}
{% endtest %}
