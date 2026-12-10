{#
  Enable incremental_strategy='delete+insert' on BigQuery.

  Stock dbt-bigquery only allows merge / insert_overwrite / microbatch. Relation
  silver with load: parent_replace needs delete-then-insert on delete_key (not
  row-unique), which merge cannot express. These overrides keep other strategies
  identical to upstream and route delete+insert through det_bq_parent_replace_merge_sql:
  one atomic MERGE (on false) that deletes every target row keyed by the batch or by
  an empty relation array, and inserts the batch. Keys compare as STRUCTs because
  BigQuery rejects multi-column IN subqueries.
#}

{% macro dbt_bigquery_validate_get_incremental_strategy(config) %}
  {%- set strategy = config.get("incremental_strategy") or 'merge' -%}

  {% set invalid_strategy_msg -%}
    Invalid incremental strategy provided: {{ strategy }}
    Expected one of: 'merge', 'insert_overwrite', 'microbatch', 'delete+insert'
  {%- endset %}
  {% if strategy not in ['merge', 'insert_overwrite', 'microbatch', 'delete+insert'] %}
    {% do exceptions.raise_compiler_error(invalid_strategy_msg) %}
  {% endif %}

  {% if strategy == 'microbatch' %}
    {% do bq_validate_microbatch_config(config) %}
  {% endif %}

  {% do return(strategy) %}
{% endmacro %}


{% macro bq_generate_incremental_build_sql(
    strategy, tmp_relation, target_relation, sql, unique_key, partition_by, partitions, dest_columns, tmp_relation_exists, copy_partitions, incremental_predicates
) %}
  {% if strategy == 'delete+insert' %}
    {%- if tmp_relation_exists -%}
      {% set source_sql = tmp_relation %}
    {%- else -%}
      {% set source_sql %}
        (
            {{ sql }}
        )
      {%- endset %}
    {%- endif -%}
    {% set build_sql = det_bq_parent_replace_merge_sql(
        target_relation, source_sql, unique_key, dest_columns, incremental_predicates
    ) %}
  {% elif strategy == 'insert_overwrite' %}
    {% set build_sql = bq_generate_incremental_insert_overwrite_build_sql(
        tmp_relation, target_relation, sql, unique_key, partition_by, partitions, dest_columns, tmp_relation_exists, copy_partitions
    ) %}
  {% elif strategy == 'microbatch' %}
    {% set build_sql = bq_generate_microbatch_build_sql(
        tmp_relation, target_relation, sql, unique_key, partition_by, partitions, dest_columns, tmp_relation_exists, copy_partitions
    ) %}
  {% else %} {# strategy == 'merge' #}
    {% set build_sql = bq_generate_incremental_merge_build_sql(
        tmp_relation, target_relation, sql, unique_key, partition_by, dest_columns, tmp_relation_exists, incremental_predicates
    ) %}
  {% endif %}

  {{ return(build_sql) }}
{% endmacro %}


{% macro det_bq_parent_replace_merge_sql(target, source, unique_key, dest_columns, incremental_predicates) -%}
  {%- set unique_key = [unique_key] if unique_key is string else unique_key -%}
  {%- set dest_cols_csv = get_quoted_csv(dest_columns | map(attribute="name")) -%}
  {%- set path_chain = config.get('det_relation_path_chain') or [] -%}
  {%- set levels = range(path_chain | length) if config.get('det_parent_replace') and config.get('det_parent_key') else [] -%}
declare det_replace_keys default array(
  select distinct as struct {{ unique_key | join(', ') }}
  from {{ source }} as DBT_INTERNAL_SOURCE
);
{%- for level_k in levels %}
declare det_empty_keys_{{ level_k }} default array(
  select distinct as struct {{ _det_relation_level_key_cols(level_k) | join(', ') }}
  from (
{{ _det_relation_empty_keys_subquery(level_k) }}
  ) as __det_empty_keys_{{ level_k }}
);
{%- endfor %}

merge into {{ target }} as DBT_INTERNAL_DEST
using {{ source }} as DBT_INTERNAL_SOURCE
on false
when not matched by source and (
  struct({% for k in unique_key %}DBT_INTERNAL_DEST.{{ k }}{{ ", " if not loop.last }}{% endfor %}) in unnest(det_replace_keys)
  {%- for level_k in levels %}
  or struct({% for k in _det_relation_level_key_cols(level_k) %}DBT_INTERNAL_DEST.{{ k }}{{ ", " if not loop.last }}{% endfor %}) in unnest(det_empty_keys_{{ level_k }})
  {%- endfor %}
)
{%- for predicate in incremental_predicates or [] %}
  and {{ predicate }}
{%- endfor %}
then delete
when not matched then insert ({{ dest_cols_csv }}) values ({{ dest_cols_csv }})
{%- endmacro %}
