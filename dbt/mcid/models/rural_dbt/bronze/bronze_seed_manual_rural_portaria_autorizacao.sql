{{ config(materialized="table") }}

-- Bronze: anexos das portarias de autorização de contratação do Rural (Seleção 2023 e Seleção
-- 2025), extraídos dos PDFs compilados. Cada portaria é um dado estático no lake (contrato
-- portarias_anexos); aqui só são empilhadas, com o nome da tabela de origem. Espelho da carga
-- vigente de cada uma, tudo em texto: a prata lê com
-- `tipado(..., extras=['tabela_origem'])`. Grão: linha do anexo (proposta autorizada).
--
-- Para incluir uma portaria nova: declarar o dataset no contrato portarias_anexos (com os tipos
-- das colunas), subir o anexo no raw (contracts/README.md, "Dados estáticos"), rodar o gerador
-- de sources e acrescentar a tabela na lista abaixo.
{% set tabelas = [
    "rural_portaria_autorizacao_1133_2024",
    "rural_portaria_autorizacao_1346_2024",
    "rural_portaria_autorizacao_1386_2024",
    "rural_portaria_autorizacao_278_2025",
    "rural_portaria_autorizacao_562_2025",
    "rural_portaria_autorizacao_1362_2026",
    "rural_portaria_autorizacao_1449_2026",
] %}

{% call duckdb_query() %}
    {% for t in tabelas %}
        select '{{ t }}' as tabela_origem, *
        from {{ fonte_lake(t, "portarias_anexos", ultima_carga=true) }}
        {% if not loop.last %}
            union all by name
        {% endif %}
    {% endfor %}
{% endcall %}
