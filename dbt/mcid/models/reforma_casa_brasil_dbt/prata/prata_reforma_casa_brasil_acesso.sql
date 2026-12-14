{{ config(materialized="table") }}

-- SQL do DuckDB, que roda no pg_duckdb dentro do envelope duckdb_query(), no mesmo motor em
-- que rodava no antigo target prod_duckdb. As tabelas do banco entram por rel_pgduckdb().
--
-- As pessoas são filtradas pelos CPFs e NIS dos contratos ANTES do row_number, e só com as
-- colunas usadas. Ordenar o CadÚnico inteiro (~95 milhões de pessoas, 19 GB) não cabe no
-- duckdb.max_memory, e o pg_duckdb não deixa o DuckDB usar o disco. O filtro mantém
-- partições inteiras de cada CPF/NIS, então o row_number escolhe a mesma pessoa que
-- escolheria no CadÚnico inteiro.
{% set colunas_pessoa %}
    id_pessoa,
    codigo_familiar,
    codigo_sexo,
    codigo_raca_cor,
    codigo_deficiencia,
    codigo_parentesco_responsavel
{% endset %}
{% call duckdb_query() %}
    with
        pessoas_cpf as (
            select
                cpf_hmac,
                {{ colunas_pessoa }},
                row_number() over (partition by cpf_hmac order by id_pessoa) as rn
            from {{ rel_pgduckdb(ref('prata_reforma_casa_brasil_pessoa')) }}
            where
                cpf_hmac in (
                    select cpf_hmac
                    from {{ rel_pgduckdb(ref('prata_reforma_casa_brasil_contrato')) }}
                    where cpf_hmac is not null
                )
        ),
        pessoas_nis as (
            select
                nis_hmac,
                {{ colunas_pessoa }},
                row_number() over (partition by nis_hmac order by id_pessoa) as rn
            from {{ rel_pgduckdb(ref('prata_reforma_casa_brasil_pessoa')) }}
            where
                nis_hmac in (
                    select nis_hmac
                    from {{ rel_pgduckdb(ref('prata_reforma_casa_brasil_contrato')) }}
                    where nis_hmac is not null
                )
        ),
        -- materialized: a integrada é lida duas vezes (no filtro das famílias e no select
        -- final), e recalculá-la voltaria a ler o CadÚnico inteiro de novo
        integrada as materialized (
            select
                c.*,
                coalesce(pc.id_pessoa, pn.id_pessoa) as id_pessoa_cadunico,
                coalesce(pc.codigo_familiar, pn.codigo_familiar) as codigo_familiar,
                coalesce(pc.codigo_sexo, pn.codigo_sexo) as codigo_sexo_cadunico,
                coalesce(pc.codigo_raca_cor, pn.codigo_raca_cor) as codigo_raca_cor,
                coalesce(pc.codigo_deficiencia, pn.codigo_deficiencia) as codigo_deficiencia,
                coalesce(
                    pc.codigo_parentesco_responsavel, pn.codigo_parentesco_responsavel
                ) as codigo_parentesco_responsavel,
                case
                    when pc.id_pessoa is not null
                    then 'cpf_hmac'
                    when pn.id_pessoa is not null
                    then 'nis_hmac'
                    else 'sem_correspondencia'
                end as metodo_vinculo_cadunico
            from {{ rel_pgduckdb(ref('prata_reforma_casa_brasil_contrato')) }} c
            left join pessoas_cpf pc on c.cpf_hmac = pc.cpf_hmac and pc.rn = 1
            left join pessoas_nis pn on pc.id_pessoa is null and c.nis_hmac = pn.nis_hmac and pn.rn = 1
        ),
        -- só as famílias dos contratos: juntar as ~9 milhões inteiras também pesa na memória
        familias as (
            select *
            from {{ rel_pgduckdb(ref('prata_reforma_casa_brasil_familia')) }}
            where
                codigo_familiar in (
                    select codigo_familiar from integrada where codigo_familiar is not null
                )
        )

    select
        i.*,
        (i.id_pessoa_cadunico is not null) as indicador_encontrado_cadunico,
        f.codigo_ibge_cadastro,
        f.situacao_cadastral_familia,
        f.marcador_pbf,
        f.renda_media_familiar,
        f.renda_total_familiar,
        f.quantidade_membros,
        f.quantidade_pessoas_domicilio,
        f.quantidade_comodos,
        f.quantidade_dormitorios,
        f.pessoas_por_dormitorio,
        f.codigo_local_domicilio,
        f.codigo_especie_domicilio,
        f.codigo_material_piso,
        f.codigo_material_domicilio,
        f.codigo_agua_canalizada,
        f.codigo_abastecimento_agua,
        f.codigo_banheiro,
        f.codigo_escoamento_sanitario,
        f.codigo_destino_lixo,
        f.codigo_iluminacao,
        f.codigo_calcamento,
        f.indicador_familia_indigena,
        f.indicador_familia_quilombola,
        f.indicador_inadequacao_observavel,
        current_timestamp as dt_integracao
    from integrada i
    left join familias f on i.codigo_familiar = f.codigo_familiar
{% endcall %}
