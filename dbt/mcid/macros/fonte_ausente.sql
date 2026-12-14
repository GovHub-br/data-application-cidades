{#
    Model sem a fonte não roda, nem o que depende dele.

    Cada ambiente recebe as cargas em momentos diferentes (o RustFS do ministério não tem tudo o
    que o lab tem). A materialização `table` confere as fontes do model antes de criar e, se falta
    alguma, para com "FONTE AUSENTE". No Airflow, helpers/dbt_fonte_ausente.py transforma esse
    erro em task `skipped`, e o que depende dela é pulado junto; a tabela que já existir fica como
    está. Credencial, rede ou bucket errado continuam sendo falha.
#}
{% macro lake_tem_arquivo(caminho) -%}
    {#- Sem curinga, o glob do DuckDB devolve o caminho sem conferir no S3: a classe de um
        caractere no fim (`.parque[t]`) obriga a listar. -#}
    {%- set padrao = caminho if modules.re.search("[*?\[]", caminho) else caminho[:-1] ~ "[" ~ caminho[-1] ~ "]" -%}
    {%- set achados = run_query(
        "select * from duckdb.query($glob$select count(*) as n from glob('" ~ padrao ~ "')$glob$) as r"
    ) -%}
    {{ return(achados.columns[0].values()[0] | int > 0) }}
{%- endmacro %}


{% macro fontes_ausentes(sql_compilado) %}
    {%- set ausentes = [] -%}
    {%- for caminho in modules.re.findall("'(s3://[^']+)'", sql_compilado) | unique -%}
        {%- if not lake_tem_arquivo(caminho) -%} {%- do ausentes.append(caminho) -%} {%- endif -%}
    {%- endfor -%}
    {%- for id in model.depends_on.nodes if id.startswith("source.") -%}
        {%- set fonte = graph.sources[id] -%}
        {#- fonte com meta.caminho é parquet, já conferida acima -#}
        {%- if not fonte.meta.get("caminho") and load_relation(
            api.Relation.create(
                database=fonte.database, schema=fonte.schema, identifier=fonte.identifier
            )
        ) is none -%}
            {%- do ausentes.append(fonte.schema ~ "." ~ fonte.identifier) -%}
        {%- endif -%}
    {%- endfor -%}
    {{ return(ausentes) }}
{% endmacro %}


{% materialization table, adapter='postgres' %}
    {%- set ausentes = fontes_ausentes(sql) -%}
    {%- if ausentes -%}
        {{ exceptions.raise_compiler_error("FONTE AUSENTE: " ~ ausentes | join(", ")) }}
    {%- endif -%}
    {%- if fonte_inalterada(sql) -%}
        {%- do log(this ~ " mantida: o arquivo de origem e o SQL não mudaram", info=true) -%}
        {%- call noop_statement("main", "FONTE INALTERADA") -%} {{ sql }} {%- endcall -%}
        {{ return({"relations": [this]}) }}
    {%- endif -%}
    {%- set resultado = dbt.materialization_table_default() -%}
    {%- do gravar_marca_da_tabela(sql) -%}
    {{ return(resultado) }}
{% endmaterialization %}
