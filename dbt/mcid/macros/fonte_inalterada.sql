{#
    Model grande de fonte que quase não muda só é recriado quando o arquivo de origem muda.

    Recriar uma tabela regrava todas as linhas, e tudo o que se grava vai também para o WAL e
    para o backup. Para entrar na regra, o model diz em qual coluna guarda o hash do arquivo de
    origem (o `_source_hash` que a staging calcula):

        {{ config(materialized="table", meta={"coluna_hash_fonte": "_source_hash"}) }}

    A materialização `table` compara o hash gravado na tabela com o atual: o do parquet, se o
    model lê o lake, ou o da tabela pai, que também precisa ter `coluna_hash_fonte`. Iguais, a
    tabela fica como está. Vale só para model de um arquivo por vez: a comparação lê uma linha.

    O hash não enxerga mudança no SQL do model nem na conversão da staging. Nesses casos, e
    para forçar: `dbt run --full-refresh --select <model>`.
#}
{% macro fonte_inalterada(sql_compilado) %}
    {%- set coluna = model.config.meta.get("coluna_hash_fonte") -%}
    {%- if not coluna or should_full_refresh() or load_cached_relation(this) is none -%}
        {{ return(false) }}
    {%- endif -%}

    {%- set consultas = [] -%}
    {%- for caminho in modules.re.findall("'(s3://[^']+)'", sql_compilado) | unique -%}
        {%- do consultas.append(
            "select * from duckdb.query($hash$select _source_hash from read_parquet('"
            ~ caminho
            ~ "') limit 1$hash$) as r"
        ) -%}
    {%- endfor -%}
    {%- for id in model.depends_on.nodes if id.startswith("model.") -%}
        {%- set pai = graph.nodes[id] -%}
        {%- set coluna_pai = pai.config.meta.get("coluna_hash_fonte") -%}
        {%- if not coluna_pai -%} {{ return(false) }} {%- endif -%}
        {%- set tabela_pai = api.Relation.create(
            database=pai.database, schema=pai.schema, identifier=pai.alias
        ) -%}
        {%- do consultas.append("select " ~ coluna_pai ~ " from " ~ tabela_pai ~ " limit 1") -%}
    {%- endfor -%}

    {%- set gravado = _primeiro_valor("select " ~ coluna ~ " from " ~ this ~ " limit 1") -%}
    {%- if not gravado or not consultas -%} {{ return(false) }} {%- endif -%}
    {%- for consulta in consultas -%}
        {%- if _primeiro_valor(consulta) != gravado -%} {{ return(false) }} {%- endif -%}
    {%- endfor -%}
    {{ return(true) }}
{% endmacro %}


{% macro _primeiro_valor(consulta) %}
    {%- set valores = run_query(consulta).columns[0].values() -%}
    {{ return(valores[0] if valores else none) }}
{% endmacro %}
