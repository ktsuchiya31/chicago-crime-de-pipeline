{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {%- set base = target.schema -%}
    {%- else -%}
        {%- set base = custom_schema_name | trim -%}
    {%- endif -%}
    {#- The ci target builds into ci_-prefixed schemas so CI never touches production. -#}
    {%- if target.name == 'ci' -%}
        ci_{{ base }}
    {%- else -%}
        {{ base }}
    {%- endif -%}
{%- endmacro %}