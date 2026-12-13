-- O padrão do dbt concatena o schema do perfil com o do modelo
-- (public_silver). Aqui o schema configurado é usado como está, para as
-- camadas terem o nome do medalhão no banco: silver, gold, snapshots.
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
