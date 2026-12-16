# scripts/database (aposentado)

SQLs numerados que carregavam à mão os dados manuais do boletim de conjuntura nas tabelas
`bronze.bronze_manual_*` e `bronze.bronze_cbic_lancamentos_vendas`. Pararam na 0012 (3T2026).

Desde 12/2026 esses dados são dado estático no lake (contrato `conjuntura_manual_boletim`), e
as tabelas são models do dbt que leem a staging. Edição nova sobe no raw, numa pasta
`load_id=` nova (`contracts/README.md`, "Dados estáticos"). Os SQLs ficam só como registro de
como cada edição entrou; o `scripts/conjuntura/aplicar_migracoes_manuais.py` não os aplica mais.
