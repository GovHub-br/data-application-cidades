{#
    Resolve uma fonte declarada em `sources.yml` para a chamada `read_parquet`
    correspondente no MinIO.

    Por que existe: os caminhos dos parquets do lake estavam repetidos como
    string literal dentro de cada model bronze. Isso deixava a linhagem do dbt
    começar na bronze (tudo acima ficava invisível) e espalhava o caminho por
    28 arquivos — trocar um bucket ou um prefixo virava caça ao literal.

    Aqui o caminho fica declarado num lugar só (`sources.yml`, campo
    `meta.caminho`) e a chamada a `source()` registra a dependência no grafo,
    então a linhagem passa a mostrar a origem.

    Uso no model bronze:
        select * from {{ fonte_lake('ibge_sinapi') }}

    `ultima_carga=true` lê só a carga mais nova (o `load_id=` de maior valor) de um caminho
    com `load_id=*/`. Serve ao dado estático, em que cada carga traz o dado inteiro e a bronze
    é o espelho da carga vigente; a prata lê com `tipado()`.
#}
{% macro fonte_lake(
    nome_tabela,
    nome_fonte='lake_staging',
    filename=false,
    union_by_name=false,
    ultima_carga=false
) %}
    {#- registra a dependência no grafo do dbt (o Relation em si não é usado:
        o dado é parquet no object storage, não uma tabela do Postgres) -#}
    {%- set _ = source(nome_fonte, nome_tabela) -%}

    {%- set bucket = var('lake_bucket', 'data-lake-mcid') -%}

    {#- `graph` só está populado na fase de execução; no primeiro passe (parse)
        ele vem vazio, então o lookup precisa ficar atrás do guard `execute`,
        senão todo model quebra na análise com "não tem meta.caminho". -#}
    {%- if execute -%}
        {%- set caminho = namespace(valor=none, mais_recente=false) -%}
        {%- for no in graph.sources.values() -%}
            {%- if no.source_name == nome_fonte and no.name == nome_tabela -%}
                {%- set caminho.valor = no.meta.get('caminho') -%}
                {%- set caminho.mais_recente = no.meta.get('mais_recente', false) -%}
            {%- endif -%}
        {%- endfor -%}

        {%- if not caminho.valor -%}
            {{ exceptions.raise_compiler_error(
                "fonte_lake: '" ~ nome_tabela ~ "' não tem meta.caminho em sources.yml") }}
        {%- endif -%}

        {#- `meta.mais_recente`: lê só a entrega vigente. Vence a maior data de referência, que
            está no nome (do arquivo ou do .zip em que ele veio, sem `_`: 2026_01 e 202610 ficam
            comparáveis), e a carga (`load_id=`) só desempata: uma carga nova pode trazer entrega
            antiga. Sem arquivo, fica o padrão, e a materialização acusa a fonte ausente. -#}
        {%- if caminho.mais_recente -%}
            {%- set achados = run_query(
                "select * from duckdb.query($glob$select file from glob('s3://"
                ~ bucket ~ "/" ~ caminho.valor
                ~ "') order by replace(regexp_extract(file, '(?:.*/load_id=[^/]+/|.*/)(.*)', 1), '_', '') desc,"
                ~ " split_part(split_part(file, 'load_id=', 2), '/', 1) desc, file limit 1$glob$)"
            ).columns[0].values() -%}
            {%- if achados -%}
                {%- set caminho.valor = achados[0] | replace('s3://' ~ bucket ~ '/', '') -%}
            {%- endif -%}
        {%- endif -%}

        {#- `ultima_carga`: a pasta de carga de maior valor vence (o `load_id` é um instante UTC,
            que ordena como texto). Sem arquivo, fica o padrão, e a materialização acusa a
            fonte ausente. -#}
        {%- if ultima_carga and 'load_id=*' in caminho.valor -%}
            {%- set consulta = "select max(split_part(split_part(file, 'load_id=', 2), '/', 1))"
                ~ " from glob('s3://" ~ bucket ~ "/" ~ caminho.valor ~ "')" -%}
            {%- if target.type != 'duckdb' -%}
                {%- set consulta = "select * from duckdb.query($glob$" ~ consulta ~ "$glob$)" -%}
            {%- endif -%}
            {%- set carga = run_query(consulta).columns[0].values()[0] -%}
            {%- if carga -%}
                {%- set caminho.valor = caminho.valor | replace('load_id=*', 'load_id=' ~ carga) -%}
            {%- endif -%}
        {%- endif -%}

        {#- Ingestão nova (ADR-0005): o caminho cobre todas as cargas `load_id=*/`.
            A bronze guarda todas (a prata escolhe com `ultima_carga()`); cargas de
            épocas diferentes podem ter colunas diferentes, e a pasta `load_id=` não
            deve virar coluna (a carga já vem em `_load_id`). -#}
        {%- set cargas = 'load_id=' in caminho.valor -%}
        read_parquet(
            's3://{{ bucket }}/{{ caminho.valor }}'
            {%- if filename %}, filename => true{% endif -%}
            {%- if union_by_name or cargas %}, union_by_name => true{% endif -%}
            {%- if cargas %}, hive_partitioning => false{% endif -%}
        )
    {%- else -%}
        {#- placeholder só para o parse; nunca chega a ser executado -#}
        read_parquet('s3://{{ bucket }}/__parse__')
    {%- endif -%}
{% endmacro %}
