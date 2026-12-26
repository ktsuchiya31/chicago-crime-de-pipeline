{# Removes the throwaway schemas created by the ci target. Refuses to run against any other target. #}
{% macro drop_ci_schemas() %}
    {% if target.name != 'ci' %}
        {{ exceptions.raise_compiler_error("drop_ci_schemas may only be run with --target ci") }}
    {% endif %}
    {% for schema_name in ['ci_chicago_staging', 'ci_chicago_marts'] %}
        {% do run_query('drop schema if exists ' ~ schema_name ~ ' cascade') %}
    {% endfor %}
    {% do adapter.commit() %}
{% endmacro %}
