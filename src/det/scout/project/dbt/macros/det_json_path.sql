{#
  JSON path helpers for scaffolded nested flatten / relation unnest.
  DuckDB uses json_extract_string; BigQuery uses json_value.
#}

{% macro det_json_path_text(col, path) -%}
(
  case
    when {% if target.name == 'bigquery' %}{{ det_bq_col(col) }}{% else %}{{ col }}{% endif %} is null then null
    {% if target.name == 'bigquery' %}
    {#- json_value takes JSON or STRING (BigLake text); casting JSON to STRING fails to compile. -#}
    else json_value({{ det_bq_col(col) }}, '{{ path }}')
    {% else %}
    else json_extract_string({{ col }}, '{{ path }}')
    {% endif %}
  end
)
{%- endmacro %}

{% macro det_json_path_string(col, path) -%}
nullif(trim({{ det_json_path_text(col, path) }}), '')
{%- endmacro %}

{% macro det_json_path_integer(col, path) -%}
{% if target.name == 'bigquery' %}
safe_cast(nullif(trim({{ det_json_path_text(col, path) }}), '') as int64)
{% else %}
try_cast(nullif(trim({{ det_json_path_text(col, path) }}), '') as integer)
{% endif %}
{%- endmacro %}

{% macro det_json_path_double(col, path) -%}
{% if target.name == 'bigquery' %}
safe_cast(nullif(trim({{ det_json_path_text(col, path) }}), '') as float64)
{% else %}
try_cast(nullif(trim({{ det_json_path_text(col, path) }}), '') as double)
{% endif %}
{%- endmacro %}

{% macro det_json_path_boolean(col, path) -%}
{% if target.name == 'bigquery' %}
safe_cast(nullif(trim({{ det_json_path_text(col, path) }}), '') as bool)
{% else %}
try_cast(nullif(trim({{ det_json_path_text(col, path) }}), '') as boolean)
{% endif %}
{%- endmacro %}

{% macro det_unnest_json_array(col) -%}
{% if target.name == 'bigquery' %}
unnest(json_query_array({{ det_bq_col(col) }}))
{% else %}
unnest(CAST({{ col }} AS JSON[]))
{% endif %}
{%- endmacro %}

{#
  Relation unnest exposing alias._rel / alias.__rel_index (1-based on both targets).
  BigQuery rejects correlated FROM subqueries, so it unnests an ARRAY of structs.
#}
{% macro det_relation_unnest(src, alias, path=none) -%}
{% if target.name == 'bigquery' -%}
unnest(array(
  select as struct __el as _rel, __off + 1 as __rel_index
  from unnest(json_query_array({{ src }}{% if path %}, '{{ path }}'{% endif %})) as __el with offset as __off
)) as {{ alias }}
{%- else -%}
unnest(cast({% if path %}json_extract({{ src }}, '{{ path }}'){% else %}{{ src }}{% endif %} as JSON[])) with ordinality as {{ alias }}(_rel, __rel_index)
{%- endif %}
{%- endmacro %}
