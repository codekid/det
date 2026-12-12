{% macro det_dedupe_latest_run(
    relation,
    partition_by=["__row_hash"],
    order_by=["__extract_run_datetime desc"]
) %}
{#
  Keep one row per identity key. Defaults match DET's append-only bronze:
  latest __extract_run_datetime wins per __row_hash.

  `partition_by` / `order_by` are SQL fragments (column names or "col desc").
  `relation` is a CTE name or relation (e.g. base, or ref('stg_x')).
#}
select * {% if target.name == 'bigquery' %}except (__rn){% else %}exclude (__rn){% endif %}
from (
    select
        *,
        row_number() over (
            {#- BigQuery cannot partition by FLOAT64 / JSON / STRUCT keys; their JSON text can. #}
            partition by {% if target.name == 'bigquery' %}{% for key in partition_by %}to_json_string({{ key }}){{ ", " if not loop.last }}{% endfor %}{% else %}{{ partition_by | join(", ") }}{% endif %}
            order by {{ order_by | join(", ") }}
        ) as __rn
    from {{ relation }}
) __deduped
where __rn = 1
{% endmacro %}
