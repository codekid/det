{#
  Enable incremental_strategy='delete+insert' on BigQuery.

  Stock dbt-bigquery only allows merge / insert_overwrite / microbatch. Relation
  silver with load: parent_replace needs delete-then-insert on delete_key (not
  row-unique), which merge cannot express. These overrides keep other strategies
  identical to upstream and route delete+insert through det_bq_parent_replace_sql:
  one transaction that deletes every target row keyed by the batch or by an empty
  relation array, then inserts the batch (rolled back if any statement fails). Keys
  compare as to_json_string(struct(...)): BigQuery rejects multi-column IN subqueries,
  and JSON equality matches NULL key parts. No script variables (1 MB limit each).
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
    {% set build_sql = det_bq_parent_replace_sql(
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


{% macro det_bq_parent_replace_sql(target, source, unique_key, dest_columns, incremental_predicates) -%}
  {%- set unique_key = [unique_key] if unique_key is string else unique_key -%}
  {%- set dest_cols_csv = get_quoted_csv(dest_columns | map(attribute="name")) -%}
  {%- set path_chain = config.get('det_relation_path_chain') or [] -%}
  {%- set levels = range(path_chain | length) if config.get('det_parent_replace') and config.get('det_parent_key') else [] -%}
  {%- set batch = source if source is not string else '__det_batch' -%}
{%- if source is string %}
{#- Snapshot first: the model SQL filters on max(watermark) of the target, which the delete changes. #}
create temp table __det_batch as select * from {{ source }};
{%- endif %}
begin transaction;
{%- if unique_key %}

delete from {{ target }} as DBT_INTERNAL_DEST
where (
  to_json_string(struct({% for k in unique_key %}DBT_INTERNAL_DEST.{{ k }}{{ ", " if not loop.last }}{% endfor %})) in (
    select to_json_string(struct({{ unique_key | join(', ') }})) from {{ batch }}
  )
  {%- for level_k in levels %}
  {%- set key_cols = _det_relation_level_key_cols(level_k) %}
  or to_json_string(struct({% for k in key_cols %}DBT_INTERNAL_DEST.{{ k }}{{ ", " if not loop.last }}{% endfor %})) in (
    select to_json_string(struct({{ key_cols | join(', ') }}))
    from (
{{ _det_relation_empty_keys_subquery(level_k) }}
    ) as __det_empty_keys_{{ level_k }}
  )
  {%- endfor %}
)
{%- for predicate in incremental_predicates or [] %}
  and {{ predicate }}
{%- endfor %};
{%- endif %}

insert into {{ target }} ({{ dest_cols_csv }})
select {{ dest_cols_csv }} from {{ batch }};

commit transaction;
{%- endmacro %}
