{#
    A bronze de um dado estático, com os tipos do contrato.

    A bronze de dado estático é o espelho da carga vigente na staging (`fonte_lake(...,
    ultima_carga=true)`): todas as colunas em texto, célula vazia como '' e as colunas de
    linhagem (`_source_file`, `_load_id`...). O tipo de cada coluna está no contrato
    (`physicalType`), que o gerador leva ao `data_type` do source. `tipado()` devolve a bronze
    como subconsulta: '' vira nulo, cada coluna vai para o tipo do contrato (sem tipo, fica
    texto) e a linhagem fica de fora. É assim que a prata lê essas bronzes, no lugar do ref():

        from {{ tipado(ref('bronze_manual_dados_mensais')) }} as b

    A subconsulta precisa de alias. `extras` são colunas que a própria bronze acrescenta antes
    das do contrato (a `tabela_origem` da bronze que empilha várias fontes); saem em texto.
#}
{% macro tipado(relacao, extras=[]) -%}
    {%- if not execute -%} (select * from {{ relacao }})
    {%- else -%}
        (
            select
                {%- for c in extras %} nullif("{{ c }}", '') as "{{ c }}",
                {% endfor %}
                {%- for c in colunas_do_contrato(relacao) %}
                    nullif("{{ c.nome }}", '')
                    {%- if c.tipo %}::{{ c.tipo }}{% endif %} as "{{ c.nome }}"
                    {{- "," if not loop.last }}
                {%- endfor %}
            from {{ relacao }}
        )
    {%- endif -%}
{%- endmacro %}


{#-
    Os nomes das colunas do contrato, entre aspas e separados por vírgula, menos as excluídas:
    serve para o `select` que quer todas as colunas de `tipado()` menos algumas.

        select {{ colunas_tipadas(ref('bronze_x'), excluir=['coluna_vazia']) }}
        from {{ tipado(ref('bronze_x')) }} as b
-#}
{% macro colunas_tipadas(relacao, excluir=[]) -%}
    {%- if not execute -%} *
    {%- else -%}
        {%- set nomes = colunas_do_contrato(relacao) | map(attribute="nome") | reject(
            "in", excluir
        ) | list -%}
        {%- for n in nomes %} "{{ n }}"{{ ", " if not loop.last }}
        {% endfor -%}
    {%- endif -%}
{%- endmacro %}


{#- As colunas que o contrato declara para as fontes da bronze, na ordem do contrato, cada uma
    com o tipo (`data_type` do source; sem ele, texto). Só roda na execução (usa o `graph`). -#}
{% macro colunas_do_contrato(relacao) -%}
    {%- set bronze = namespace(no=none) -%}
    {%- for no in graph.nodes.values() -%}
        {%- if no.resource_type == "model" and no.name == relacao.identifier -%}
            {%- set bronze.no = no -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if bronze.no is none -%}
        {{ exceptions.raise_compiler_error("tipado: " ~ relacao.identifier ~ " não é um model") }}
    {%- endif -%}
    {%- set colunas = [] -%}
    {%- set vistas = [] -%}
    {%- for id in bronze.no.depends_on.nodes if id.startswith("source.") -%}
        {%- for c in graph.sources[id].columns.values() if c.name not in vistas -%}
            {%- do vistas.append(c.name) -%}
            {%- do colunas.append({"nome": c.name, "tipo": c.data_type}) -%}
        {%- endfor -%}
    {%- endfor -%}
    {%- if not colunas -%}
        {{ exceptions.raise_compiler_error(
            "tipado: as fontes de " ~ relacao.identifier ~ " não declaram colunas no contrato") }}
    {%- endif -%}
    {{ return(colunas) }}
{%- endmacro %}
