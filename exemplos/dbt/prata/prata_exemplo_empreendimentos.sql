-- materialized="incremental": em vez de refazer a tabela inteira, cada `dbt run`
-- processa só as cargas novas e junta com o que já está lá.
--
--   unique_key: o que identifica um empreendimento. Se ele chegar de novo numa
--               carga nova, a linha antiga é trocada pela nova (não duplica).
--   incremental_strategy="delete+insert": apaga as linhas com a mesma chave e
--               insere as novas.
--   on_schema_change="append_new_columns": se o arquivo ganhar uma coluna, ela é
--               acrescentada na tabela sem precisar recriar tudo.
--
-- Para jogar fora o que existe e reconstruir do zero (por exemplo, depois de
-- mudar uma regra deste SQL), rode com --full-refresh:
--
--   dbt run --select prata_exemplo_empreendimentos --full-refresh
{{
    config(
        materialized="incremental",
        unique_key=["cod_ibge_municipio", "nome_empreendimento"],
        incremental_strategy="delete+insert",
        on_schema_change="append_new_columns",
    )
}}

-- A prata tipa cada coluna (a bronze trouxe tudo como texto):
--   - código do município e quantidades viram número;
--   - a data, que vem como dd/mm/aaaa, vira date.
with
    tipado as (
        select
            cast(cod_ibge_municipio as integer) as cod_ibge_municipio,
            trim(nome_empreendimento) as nome_empreendimento,
            cast(uh_contratadas as integer) as uh_contratadas,
            cast(uh_entregues as integer) as uh_entregues,
            strptime(data_contratacao, '%d/%m/%Y')::date as data_contratacao,
            filename as carga  -- de qual arquivo (carga) veio a linha
        from {{ ref("bronze_exemplo_sftp_empreendimentos") }}

        {% if is_incremental() %}
            -- Só existe nas rodadas incrementais: pega apenas as cargas mais novas
            -- que a última já gravada. `{{ this }}` é a própria tabela da prata.
            -- Na primeira rodada e no --full-refresh este filtro some e lê tudo.
            where filename > (select max(carga) from {{ this }})
        {% endif %}
    )

-- Se o mesmo empreendimento veio em mais de uma carga, fica a mais recente.
select *
from tipado
qualify
    row_number() over (
        partition by cod_ibge_municipio, nome_empreendimento order by carga desc
    )
    = 1
