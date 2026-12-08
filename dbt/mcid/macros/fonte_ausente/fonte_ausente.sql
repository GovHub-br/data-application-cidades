{#
    Fonte que ainda não chegou ao ambiente não derruba o projeto.

    Cada ambiente recebe as cargas em momentos diferentes (o RustFS do ministério não tem tudo o
    que o lab tem). Sem isto, um parquet ausente falhava a bronze, e tudo que depende dela ficava
    em upstream_failed. A materialização `table` confere as fontes do model antes de criar:

    - todas existem: o `table` padrão do dbt;
    - falta alguma, e a tabela já existe: fica a última versão que deu certo;
    - falta alguma, e a tabela não existe: nasce vazia, com as colunas de colunas_da_fonte().

    Nos dois últimos casos o model termina com a mensagem "FONTE AUSENTE", que vai para
    lake._dbt_log (registrar_execucao_dbt). Quando a fonte chega, a próxima execução carrega.
    Só a AUSÊNCIA é tolerada: credencial, rede ou bucket errado continuam falhando.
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


{% macro select_vazio(nome) %}
    {%- set colunas = colunas_da_fonte().get(nome) -%}
    {%- if not colunas -%}
        {{ exceptions.raise_compiler_error(
            "fonte ausente, e " ~ nome ~ " não está em macros/fonte_ausente/colunas_da_fonte.sql") }}
    {%- endif -%}
    select
        {%- for coluna in colunas.split("|") %}
            {%- set nome_coluna, _, tipo = coluna.partition(":") %}
            null::{{ tipo or "text" }} as {{ adapter.quote(nome_coluna) }}{{ "," if not loop.last }}
        {%- endfor %}
    where false
{% endmacro %}


{% materialization table, adapter='postgres' %}
    {%- set ausentes = fontes_ausentes(sql) -%}
    {%- if not ausentes -%} {{ return(dbt.materialization_table_default()) }} {%- endif -%}

    {%- set atual = load_cached_relation(this) -%}
    {%- set destino = this.incorporate(type="table") -%}
    {%- if atual is none -%}
        {% call statement("criar_vazia") %}
            {{ get_create_table_as_sql(False, destino, select_vazio(model.name)) }}
        {% endcall %}
        {%- do persist_docs(destino, model) -%}
        {%- do adapter.commit() -%}
    {%- endif -%}
    {%- set mensagem = "FONTE AUSENTE (" ~ ("tabela vazia" if atual is none else "tabela mantida") ~ "): " ~ ausentes | join(", ") -%}
    {%- do log(model.name ~ ": " ~ mensagem, info=true) -%}
    {%- do store_raw_result("main", message=mensagem, code="FONTE AUSENTE", rows_affected="0") -%}
    {{ return({"relations": [atual or destino]}) }}
{% endmaterialization %}
