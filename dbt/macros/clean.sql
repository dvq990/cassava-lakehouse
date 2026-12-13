{# Standardize the strings the crawlers export. try_* never fails the run on bad values:
   the value becomes NULL and the quality layer reports it as invalid_type. #}

{% macro clean_text(col) -%}
    nullif(trim({{ col }}), '')
{%- endmacro %}

{% macro to_num(col) -%}
    try_cast(replace(nullif(trim({{ col }}), ''), ',', '.') as double)
{%- endmacro %}

{% macro to_ts(col) -%}
    coalesce(
        try_strptime(nullif(trim({{ col }}), ''), '%Y-%m-%d %H:%M:%S'),
        try_strptime(nullif(trim({{ col }}), ''), '%d/%m/%Y %H:%M')
    )
{%- endmacro %}

{% macro row_hash(cols) -%}
    md5(concat_ws('|', {% for c in cols %}coalesce({{ c }}, '<null>'){% if not loop.last %}, {% endif %}{% endfor %}))
{%- endmacro %}

{# One rule = one reason. NULL raw value -> missing; present but not castable -> invalid_type. #}
{% macro missing(raw_col, name) -%}
    case when nullif(trim({{ raw_col }}), '') is null then 'missing:{{ name }}' end
{%- endmacro %}

{% macro invalid_type(raw_col, typed_col, name) -%}
    case when nullif(trim({{ raw_col }}), '') is not null and {{ typed_col }} is null then 'invalid_type:{{ name }}' end
{%- endmacro %}

{% macro reasons(exprs) -%}
    list_filter([{{ exprs | join(', ') }}], lambda x: x is not null)
{%- endmacro %}
