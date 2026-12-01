"""btc_ligar_ambiente — liga o que cobra por hora, uns 30 minutos antes da demo.

publicar_modelo ─────────────────────────────────────────────┐
rebobinar_assinatura -> lancar_dataflow -> aguardar_dataflow ─┴─> aquecer_estado

1. Implanta o modelo campeão no endpoint do Vertex AI (10 a 20 min; pula se já estiver).
2. Descarta mensagens antigas da assinatura e envia o pipeline ao Dataflow pelo Cloud Run Job
   lancador-dataflow (pula se o job já estiver rodando) e espera o job ficar RUNNING.
3. Aquecimento: reproduz as 25 horas anteriores à demo. O Dataflow guarda essas horas no
   estado e, a partir daí, cada hora nova já sai com features e previsão.

Parâmetros: {"aquecer": true, "inicio": "...Z", "fim": "...Z", "velocidade": 240}
Para desligar: DAG btc_desligar_ambiente.
"""

from __future__ import annotations

import logging
from datetime import timedelta

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.sdk import Param, PokeReturnValue, dag, get_current_context, task

from comum import config as cfg
from comum import gcp

log = logging.getLogger(__name__)


@dag(
    dag_id="btc_ligar_ambiente",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    params={
        "aquecer": Param(True, type="boolean", description="Reproduzir as 25 h anteriores à demo"),
        "inicio": Param(cfg.AQUECIMENTO_INICIO, type="string"),
        "fim": Param(cfg.AQUECIMENTO_FIM, type="string"),
        "velocidade": Param(240, type="integer", minimum=1, maximum=600),
    },
    tags=["trabalho-final", "ambiente", "custos"],
    doc_md=__doc__,
)
def btc_ligar_ambiente():

    @task(execution_timeout=timedelta(minutes=40))
    def publicar_modelo() -> str:
        situacao = gcp.publicar_modelo()
        log.info("endpoint: %s", situacao)
        return situacao

    @task
    def rebobinar_assinatura() -> None:
        if gcp.job_dataflow_ativo():
            log.info("job já ativo: a assinatura não é rebobinada")
            return
        gcp.rebobinar_assinatura()

    @task(execution_timeout=timedelta(minutes=20), retries=0)
    def lancar_dataflow() -> str:
        job = gcp.job_dataflow_ativo()
        if job and job["estado"] in ("JOB_STATE_CANCELLING", "JOB_STATE_DRAINING"):
            # o nome velas-btc só fica livre quando o job antigo termina de encerrar
            raise AirflowFailException(f"job anterior ainda encerrando ({job['estado']}): "
                                       "espere 1 ou 2 minutos e dispare de novo.")
        if job:
            return f"já ativo: {job}"
        return str(gcp.executar_job(cfg.JOB_LANCADOR, timeout_s=15 * 60))

    @task.sensor(poke_interval=30, timeout=15 * 60, mode="poke")
    def aguardar_dataflow() -> PokeReturnValue:
        job = gcp.job_dataflow_ativo()
        log.info("job: %s", job)
        return PokeReturnValue(is_done=bool(job and job["rodando"]), xcom_value=job)

    @task(execution_timeout=timedelta(minutes=45), retries=0)
    def aquecer_estado() -> str:
        params = get_current_context()["params"]
        if not params["aquecer"]:
            return "aquecimento pulado"
        execucao = gcp.executar_job(cfg.JOB_SIMULADOR, env={
            "INICIO": params["inicio"], "FIM": params["fim"], "VELOCIDADE": params["velocidade"]})
        return f"estado aquecido com {params['inicio']} a {params['fim']}: {execucao}"

    dataflow = rebobinar_assinatura() >> lancar_dataflow() >> aguardar_dataflow()
    [publicar_modelo(), dataflow] >> aquecer_estado()


btc_ligar_ambiente()
