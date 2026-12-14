{% materialization report_view, adapter='postgres' -%}
    {%- set reporting_schemas = {'local': 'dbt_reporting', 'fixture': 'dbt_step12_fixture'} -%}
    {%- if reporting_schemas.get(target.name) != this.schema -%}
        {{ exceptions.raise_compiler_error('Step 12 models require the reporting schema for their target') }}
    {%- endif -%}

    {%- set relation = this.incorporate(type='view') -%}
    {%- call statement('main') -%}
        create or replace view {{ relation }} as
        {{ sql }}
    {%- endcall -%}
    {%- do adapter.commit() -%}

    {{ return({'relations': [relation]}) }}
{%- endmaterialization %}
