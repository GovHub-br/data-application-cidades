"""Toda DAG importa sem erro e sem banco (ADR-0013).

Pega import que não existe mais no Airflow da imagem, dependência que falta no runtime e
leitura de configuração que quebra o parse.
"""

from pathlib import Path

from tests.conftest import TEST_ENV

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_todas_as_dags_importam(monkeypatch, tmp_path):
    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))
    monkeypatch.setenv("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
    # Vem do deploy (compose, playbook, k8s): a raiz do repositório sincronizado.
    monkeypatch.setenv("AIRFLOW_REPO_BASE", str(REPO_ROOT))
    # O Cosmos roda `dbt ls` no parse com o profile da postgres_default (não conecta) e
    # guardaria o resultado numa Variable do banco, que o teste não tem.
    monkeypatch.setenv("AIRFLOW__COSMOS__ENABLE_CACHE", "False")
    monkeypatch.setenv(
        "AIRFLOW_CONN_POSTGRES_DEFAULT", "postgres://teste:teste@postgres:5432/teste"
    )
    # Os dois `dbt ls` passam dos 30 s padrão por arquivo numa máquina lenta da CI.
    monkeypatch.setenv("AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT", "300")
    for chave, valor in TEST_ENV.items():
        monkeypatch.setenv(chave, valor)
    # O ambiente do MCid não tem as DB_DW_*: as DAGs leem o DW pela connection.
    for chave in [c for c in TEST_ENV if c.startswith("DB_DW_")]:
        monkeypatch.delenv(chave)
    from airflow.dag_processing.dagbag import DagBag

    dagbag = DagBag(dag_folder=str(REPO_ROOT / "dags"))

    assert not dagbag.import_errors, "\n\n".join(
        f"{arquivo}:\n{erro}" for arquivo, erro in dagbag.import_errors.items()
    )
    assert dagbag.dags
    # `cleanup` com all_done como única folha deixava verde a execução cujo extract
    # falhou; como teardown, ela roda sempre e não conta para o estado da execução
    cleanups = [d.get_task("cleanup") for d in dagbag.dags.values() if d.has_task("cleanup")]
    assert cleanups and all(t.is_teardown for t in cleanups)
    # Mesmo caso no disparo do OpenMetadata da mcid_cosmos_dag; on_failure_fail_dagrun o
    # tornaria a única folha, decidindo o estado sozinho.
    disparo = dagbag.dags["mcid_cosmos_dag"].get_task("publicar_linhagem_openmetadata")
    assert disparo.is_teardown and not disparo.on_failure_fail_dagrun
    # Na openmetadata_ingestion_dag a última task faz trabalho de verdade e não pode ser
    # teardown; quem decide o estado é a vigia, que precisa enxergar todas as outras.
    om = dagbag.dags["openmetadata_ingestion_dag"]
    vigia = om.get_task("vigia")
    assert vigia.trigger_rule == "one_failed"
    assert vigia.upstream_task_ids == {t.task_id for t in om.tasks} - {"vigia"}
    # Na conjuntura_dag a vigia olha só as ingestões, as mesmas que liberam o dbt: as tasks
    # do dbt já são folhas e contam sozinhas para o estado.
    cj = dagbag.dags["conjuntura_dag"]
    vigia = cj.get_task("vigia")
    ingestoes = cj.get_task("fontes_prontas").upstream_task_ids
    assert vigia.trigger_rule == "one_failed" and vigia.retries == 0
    assert vigia.upstream_task_ids == ingestoes
    assert ingestoes and all(t.startswith("trigger_") for t in ingestoes)
    # Na lake_transform_dag o mascaramento é opcional (skipped com a Variable em "false"):
    # a listagem roda depois dele mesmo assim, mas nunca depois de ele falhar.
    lt = dagbag.dags["lake_transform_dag"]
    assert lt.get_task("listar").trigger_rule == "none_failed"
    assert lt.get_task("listar").upstream_task_ids == {"mascarar_pii"}
    # O report é folha (falha a run com erro), e o dbt não depende dele: dispara se algo foi
    # convertido, mesmo com erro em outro arquivo. O mesmo vale para a sftp_ingest_dag.
    for dag_id, dbt in (
        ("lake_transform_dag", "executar_dbt_apos_staging"),
        ("sftp_ingest_dag", "trigger_dbt"),
    ):
        d = dagbag.dags[dag_id]
        assert d.get_task("report").trigger_rule == "all_done"
        assert not d.get_task("report").downstream_task_ids
        assert d.get_task(dbt).upstream_task_ids == {"anything_converted"}
        assert d.get_task("anything_converted").trigger_rule == "all_done"
