{#
  Create a unique index on `relation` (columns) unless that table already has one.
  For use as a post_hook on incremental models, whose `indexes` config dbt applies only
  when it (re)creates the table. The index is unnamed on purpose: during a full refresh
  the old table still exists (renamed to a backup) with its index, so a fixed name plus
  IF NOT EXISTS would see the backup's index and skip the new table.
#}
{% macro ensure_unique_index(relation, columns) -%}
do $$
begin
    if not exists (
        select 1
        from pg_index i
        join pg_class t on t.oid = i.indrelid
        join pg_namespace n on n.oid = t.relnamespace
        where n.nspname = '{{ relation.schema }}'
          and t.relname = '{{ relation.identifier }}'
          and i.indisunique
          and pg_get_indexdef(i.indexrelid) like '%({{ columns | join(", ") }})'
    ) then
        create unique index on {{ relation }} ({{ columns | join(", ") }});
    end if;
end
$$
{%- endmacro %}
