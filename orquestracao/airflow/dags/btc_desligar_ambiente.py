"""btc_desligar_ambiente — desliga o que cobra por hora, logo depois da demo.

conferir_confirmacao -> [cancelar_dataflow, despublicar_modelo] -> registrar

Mantém: API e simulador (Cloud Run escala a zero), tabelas do BigQuery, modelo no Registry e o
endpoint vazio (mesmo id, para a API voltar a funcionar quando o modelo for publicado de novo).
Disparo: Trigger DAG w/ config {"confirmar": true}.
A VM do Airflow é desligada fora daqui: bash orquestracao/gcloud/99_remover_airflow.sh
"""

from __future__ import annotations

import logging

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.sdk import Param, dag, get_current_context, task

from comum import config as cfg
from comum import gcp

log = logging.getLogger(__name__)


@dag(
    dag_id="btc_desligar_ambiente",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1},
    params={"confirmar": Param(False, type="boolean", description="Marque para confirmar")},
    tags=["trabalho-final", "ambiente", "custos"],
    doc_md=__doc__,
)
def btc_desligar_ambiente():

    @task
    def conferir_confirmacao() -> None:
        if not get_current_context()["params"]["confirmar"]:
            raise AirflowFailException('Nada desligado. Dispare com {"confirmar": true}.')

    @task
    def cancelar_dataflow() -> str:
        job = gcp.job_dataflow_ativo()
        if not job:
            return "nenhum job ativo"
        gcp.cancelar_dataflow(job["id"])
        return f"cancelamento pedido para {cfg.JOB_DATAFLOW} ({job['id']})"

    @task(execution_timeout=pendulum.duration(minutes=20))
    def despublicar_modelo() -> str:
        quantos = gcp.despublicar_modelos()
        return f"{quantos} modelo(s) retirado(s) do endpoint"

    @task
    def registrar(dataflow: str, endpoint: str) -> None:
        log.info("Dataflow: %s | Endpoint: %s", dataflow, endpoint)
        gcp.registrar_saude([{
            "verificado_em": gcp.agora_iso(), "execucao": get_current_context()["run_id"],
            "componente": "ambiente", "ok": True, "detalhe": f"desligado. {dataflow}; {endpoint}"}])

    confirmacao = conferir_confirmacao()
    dataflow, endpoint = cancelar_dataflow(), despublicar_modelo()
    confirmacao >> [dataflow, endpoint]
    registrar(dataflow, endpoint)


btc_desligar_ambiente()
