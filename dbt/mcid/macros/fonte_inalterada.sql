{#
    Model grande de fonte que quase não muda só é recriado quando muda o arquivo de origem ou
    o SQL do model.

    Recriar uma tabela regrava todas as linhas, e tudo o que se grava vai também para o WAL e
    para o backup. Para entrar na regra, o model diz em qual coluna guarda o hash do arquivo de
    origem (o `_source_hash` que a staging calcula):

        {{ config(materialized="table", meta={"coluna_hash_fonte": "_source_hash"}) }}

    A materialização `table` só mantém a tabela quando nada disto mudou:

    - a marca gravada no comentário da tabela: o md5 do SQL compilado, já com as macros
      expandidas, e do OID das tabelas pai (pai recriado tem OID novo, e o filho o acompanha);
    - o hash do arquivo: compara o gravado na tabela com o do parquet, se o model lê o lake, ou
      com o da tabela pai, que também precisa ter `coluna_hash_fonte`.

    A comparação do arquivo lê uma linha só, então vale para model de um arquivo por vez:
    caminho com curinga recria sempre. Dependência que ela não sabe comparar (seed, snapshot,
    fonte do banco) também.

    Nada disso enxerga a staging reconvertida do mesmo arquivo. Nesse caso, e para forçar, basta
    recriar a bronze: `dbt run --full-refresh --select <bronze>`.
#}
{% macro fonte_inalterada(sql_compilado) %}
    {%- set coluna = model.config.meta.get("coluna_hash_fonte") -%}
    {%- if not coluna or should_full_refresh() or load_cached_relation(this) is none -%}
        {{ return(false) }}
    {%- endif -%}
    {%- set comentario = _primeiro_valor(
        "select obj_description(to_regclass('" ~ this ~ "'), 'pg_class')"
    ) -%}
    {%- if comentario != _marca_da_tabela(sql_compilado) -%} {{ return(false) }} {%- endif -%}

    {%- set consultas = [] -%}
    {%- for caminho in modules.re.findall("'(s3://[^']+)'", sql_compilado) | unique -%}
        {%- if modules.re.search("[*?\[]", caminho) -%} {{ return(false) }} {%- endif -%}
        {%- do consultas.append(
            "select * from duckdb.query($hash$select _source_hash from read_parquet('"
            ~ caminho
            ~ "') limit 1$hash$) as r"
        ) -%}
    {%- endfor -%}
    {%- for id in model.depends_on.nodes -%}
        {%- if id.startswith("model.") -%}
            {%- set pai = graph.nodes[id] -%}
            {%- set coluna_pai = pai.config.meta.get("coluna_hash_fonte") -%}
            {%- if not coluna_pai -%} {{ return(false) }} {%- endif -%}
            {%- set tabela_pai = api.Relation.create(
                database=pai.database, schema=pai.schema, identifier=pai.alias
            ) -%}
            {%- do consultas.append("select " ~ coluna_pai ~ " from " ~ tabela_pai ~ " limit 1") -%}
        {#- fonte com meta.caminho é parquet, já comparado acima -#}
        {%- elif not (id.startswith("source.") and graph.sources[id].meta.get("caminho")) -%}
            {{ return(false) }}
        {%- endif -%}
    {%- endfor -%}

    {%- set gravado = _primeiro_valor("select " ~ coluna ~ " from " ~ this ~ " limit 1") -%}
    {%- if not gravado or not consultas -%} {{ return(false) }} {%- endif -%}
    {%- for consulta in consultas -%}
        {%- if _primeiro_valor(consulta) != gravado -%} {{ return(false) }} {%- endif -%}
    {%- endfor -%}
    {{ return(true) }}
{% endmacro %}


{#
    Grava a marca na tabela recém-criada. Roda depois do commit da materialização, numa
    transação própria: se falhar, a tabela fica sem a marca e é recriada na execução seguinte.
#}
{% macro gravar_marca_da_tabela(sql_compilado) %}
    {%- if model.config.meta.get("coluna_hash_fonte") -%}
        {%- set marca = _marca_da_tabela(sql_compilado) -%}
        {%- call statement("marca_da_tabela", auto_begin=true) -%}
            comment on table {{ this }} is '{{ marca }}'
        {%- endcall -%}
        {%- do adapter.commit() -%}
    {%- endif -%}
{% endmacro %}


{% macro _marca_da_tabela(sql_compilado) %}
    {%- set partes = [sql_compilado] -%}
    {%- for id in model.depends_on.nodes if id.startswith("model.") -%}
        {%- set pai = graph.nodes[id] -%}
        {%- set tabela_pai = api.Relation.create(
            database=pai.database, schema=pai.schema, identifier=pai.alias
        ) -%}
        {%- do partes.append(
            _primeiro_valor("select to_regclass('" ~ tabela_pai ~ "')::oid::text") | string
        ) -%}
    {%- endfor -%}
    {{ return("dbt_md5=" ~ local_md5(partes | join("|"))) }}
{% endmacro %}


{% macro _primeiro_valor(consulta) %}
    {%- set valores = run_query(consulta).columns[0].values() -%}
    {{ return(valores[0] if valores else none) }}
{% endmacro %}
