"""btc_demo_ponta_a_ponta — a demonstração do Trabalho Final, de ponta a ponta.

checar_api ──────┐
checar_endpoint ─┼─> disparar_simulador -> aguardar_previsoes -> gold_previsoes -> gold_desempenho
checar_dataflow ─┘                                                  -> checar_qualidade -> resumo

1. Confere se a API (Cloud Run), o modelo (Vertex AI) e o job de streaming (Dataflow) estão no ar.
2. Dispara o simulador (Cloud Run Job), que publica as velas de 1 minuto no Pub/Sub.
3. Espera o Dataflow fechar cada hora, calcular as features, chamar a API e gravar o evento
   enriquecido em btc_stream_previsoes.
4. Reconstrói a Gold das previsões e o desempenho diário (batch no BigQuery).
5. Confere a qualidade e registra o resumo da execução.

Pré-requisito: ambiente ligado (DAG btc_ligar_ambiente) com pelo menos 24 horas anteriores ao
`inicio` já reproduzidas: o Dataflow precisa delas para calcular as features.

Parâmetros (Trigger DAG w/ config): {"inicio": "...Z", "fim": "...Z", "velocidade": 120}
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCheckOperator,
    BigQueryInsertJobOperator,
)
from airflow.sdk import Param, PokeReturnValue, dag, get_current_context, task

from comum import config as cfg
from comum import gcp

log = logging.getLogger(__name__)


def para_datetime(texto: str) -> datetime:
    return datetime.strptime(texto, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


@dag(
    dag_id="btc_demo_ponta_a_ponta",
    schedule=None,                       # disparada na demo
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,                   # duas demos ao mesmo tempo misturariam os eventos
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    params={
        "inicio": Param(cfg.DEMO_INICIO, type="string", description="Primeira vela do replay (UTC, hora cheia)"),
        "fim": Param(cfg.DEMO_FIM, type="string", description="Fim do replay, exclusivo (UTC, hora cheia)"),
        "velocidade": Param(120, type="integer", minimum=1, maximum=600,
                            description="120 = uma hora de mercado em 30 s"),
    },
    tags=["trabalho-final", "demo"],
    doc_md=__doc__,
)
def btc_demo_ponta_a_ponta():

    @task
    def checar_api() -> str:
        estado = gcp.estado_api()
        if not estado["pronto"]:
            raise AirflowFailException(f"API fora do ar no Cloud Run: {estado}")
        saude = gcp.chamar_health(estado["url"])
        if not saude["ok"]:
            raise AirflowFailException(f"/health respondeu {saude}")
        log.info("API ok: %s, revisão %s, %d ms", estado["url"], estado["revisao"], saude["latencia_ms"])
        return estado["url"]

    @task
    def checar_endpoint() -> list[str]:
        modelos = gcp.modelos_no_endpoint()
        if not modelos:
            raise AirflowFailException("Endpoint sem modelo implantado: rode a DAG btc_ligar_ambiente.")
        return modelos

    @task
    def checar_dataflow() -> dict:
        job = gcp.job_dataflow_ativo()
        if not job or not job["rodando"]:
            raise AirflowFailException(f"Job {cfg.JOB_DATAFLOW} não está rodando ({job}): rode btc_ligar_ambiente.")
        return job

    @task(execution_timeout=timedelta(minutes=45), retries=0)
    def disparar_simulador() -> dict:
        """Publica o período pedido no Pub/Sub. Sem retry: um replay repetido duplicaria as velas."""
        params = get_current_context()["params"]
        inicio, fim = para_datetime(params["inicio"]), para_datetime(params["fim"])
        if fim <= inicio or inicio.minute or fim.minute:
            raise AirflowFailException("inicio e fim precisam ser horas cheias, com fim depois de inicio.")
        marcado = gcp.agora_iso()
        execucao = gcp.executar_job(cfg.JOB_SIMULADOR, env={
            "INICIO": params["inicio"], "FIM": params["fim"], "VELOCIDADE": params["velocidade"]})
        horas = int((fim - inicio).total_seconds() // 3600)
        log.info("simulador terminou: %s; %d horas publicadas", execucao, horas)
        return {"desde": marcado, "inicio": params["inicio"], "fim": params["fim"], "horas": horas}

    @task.sensor(poke_interval=20, timeout=20 * 60, mode="poke")
    def aguardar_previsoes(replay: dict) -> PokeReturnValue:
        """Cada hora publicada vira um evento em btc_stream_previsoes (com previsão ou com o motivo)."""
        linhas = gcp.consultar(
            f"""SELECT COUNT(DISTINCT hour) AS horas, COUNTIF(status = 'ok') AS previstas,
                       COUNTIF(status = 'erro_api') AS erros
                FROM `{cfg.TABELA_PREVISOES}`
                WHERE processado_em >= @desde AND hour >= @inicio AND hour < @fim""",
            {"desde": para_datetime(replay["desde"]), "inicio": para_datetime(replay["inicio"]),
             "fim": para_datetime(replay["fim"])})
        situacao = {**linhas[0], "esperadas": replay["horas"]}
        log.info("eventos até agora: %s", situacao)
        return PokeReturnValue(is_done=situacao["horas"] >= replay["horas"], xcom_value=situacao)

    gold_previsoes = BigQueryInsertJobOperator(
        task_id="gold_previsoes",
        configuration={"query": {"query": "{% include 'sql/02_gold_previsoes.sql' %}", "useLegacySql": False}},
        location=cfg.LOCAL_BQ,
    )
    gold_desempenho = BigQueryInsertJobOperator(
        task_id="gold_desempenho",
        configuration={"query": {"query": "{% include 'sql/03_gold_desempenho_diario.sql' %}", "useLegacySql": False}},
        location=cfg.LOCAL_BQ,
    )
    checar_qualidade = BigQueryCheckOperator(
        task_id="checar_qualidade",
        sql="sql/07_check_qualidade.sql",
        use_legacy_sql=False,
        location=cfg.LOCAL_BQ,
    )

    @task
    def resumo(replay: dict, situacao: dict) -> dict:
        linhas = gcp.consultar(
            f"""SELECT COUNT(*) AS previstas, SUM(acertou) AS acertos, COUNTIF(real IS NOT NULL) AS com_resultado,
                       CAST(AVG(latencia_ms) AS INT64) AS latencia_media_ms, MAX(latencia_ms) AS latencia_max_ms
                FROM `{cfg.TABELA_GOLD_PREVISOES}`
                WHERE hour >= @inicio AND hour < @fim""",
            {"inicio": para_datetime(replay["inicio"]), "fim": para_datetime(replay["fim"])})
        final = {**replay, **situacao, **linhas[0]}
        log.info("RESUMO DA DEMO: %s", final)
        contexto = get_current_context()
        gcp.registrar_saude([{
            "verificado_em": gcp.agora_iso(), "execucao": contexto["run_id"], "componente": "demo",
            "ok": situacao["erros"] == 0, "detalhe": str(final)}])
        return final

    replay = disparar_simulador()
    situacao = aguardar_previsoes(replay)
    [checar_api(), checar_endpoint(), checar_dataflow()] >> replay
    situacao >> gold_previsoes >> gold_desempenho >> checar_qualidade
    checar_qualidade >> resumo(replay, situacao)


btc_demo_ponta_a_ponta()
