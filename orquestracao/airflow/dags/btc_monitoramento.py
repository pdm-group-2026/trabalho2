"""btc_monitoramento — verificação de saúde a cada 30 minutos.

verificar_api ─────────┐
verificar_jobs ────────┤
verificar_ambiente ────┼─> registrar (ops_saude) -> alertar
verificar_previsoes ───┘

Cada verificação devolve {componente, ok, detalhe} e nunca derruba a DAG sozinha: todas rodam,
todas são gravadas em btc.ops_saude, e só no fim `alertar` falha (DAG vermelha) e escreve um
alerta no Cloud Logging se alguma regra foi quebrada.

Regras:
  api          serviço pronto no Cloud Run e GET /health respondendo "ok"
  jobs         a última execução de cada Cloud Run Job (simulador e lançador) não falhou
  ambiente     Dataflow e endpoint ligados juntos ou desligados juntos:
               - Dataflow sem modelo no endpoint -> toda previsão vira erro_api;
               - endpoint ligado sem Dataflow     -> crédito gasto sem uso.
  previsoes    no máximo 20% de erro_api nas horas processadas nas últimas 2 horas
               (vale a tentativa mais recente de cada hora)
"""

from __future__ import annotations

import logging
from datetime import timedelta

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.sdk import dag, get_current_context, task
from airflow.utils.trigger_rule import TriggerRule

from comum import config as cfg
from comum import gcp

log = logging.getLogger(__name__)


def resultado(componente: str, ok: bool, detalhe) -> dict:
    return {"componente": componente, "ok": bool(ok), "detalhe": str(detalhe)[:1000]}


@dag(
    dag_id="btc_monitoramento",
    schedule="*/30 * * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    dagrun_timeout=timedelta(minutes=20),
    tags=["trabalho-final", "monitoramento"],
    doc_md=__doc__,
)
def btc_monitoramento():

    @task
    def verificar_api() -> dict:
        try:
            estado = gcp.estado_api()
            if not estado["pronto"]:
                return resultado("api", False, f"serviço não está pronto: {estado['mensagem']}")
            saude = gcp.chamar_health(estado["url"])
            return resultado("api", saude["ok"], {**saude, "revisao": estado["revisao"]})
        except Exception as exc:
            return resultado("api", False, f"{type(exc).__name__}: {exc}")

    @task
    def verificar_jobs() -> dict:
        situacao, ok = {}, True
        for nome in (cfg.JOB_SIMULADOR, cfg.JOB_LANCADOR):
            try:
                ultima = gcp.ultima_execucao(nome)
            except Exception as exc:          # ex.: job não publicado (NotFound)
                situacao[nome], ok = f"{type(exc).__name__}: {exc}", False
                continue
            if ultima is None:
                situacao[nome] = "existe e nunca rodou"
            else:
                situacao[nome] = ultima
                ok = ok and not ultima["falhas"]
        return resultado("jobs", ok, situacao)

    @task
    def verificar_ambiente() -> dict:
        try:
            job = gcp.job_dataflow_ativo()
            modelos = gcp.modelos_no_endpoint()
        except Exception as exc:
            return resultado("ambiente", False, f"{type(exc).__name__}: {exc}")
        dataflow_ligado = bool(job and job["rodando"])
        endpoint_ligado = bool(modelos)
        detalhe = {"dataflow": job["estado"] if job else "desligado",
                   "endpoint": f"{len(modelos)} modelo(s)" if modelos else "sem modelo"}
        if dataflow_ligado and not endpoint_ligado:
            detalhe["problema"] = "Dataflow ligado sem modelo no endpoint: as previsões vão falhar"
        elif endpoint_ligado and not dataflow_ligado:
            detalhe["problema"] = "endpoint ligado sem Dataflow: crédito gasto sem uso"
        return resultado("ambiente", dataflow_ligado == endpoint_ligado, detalhe)

    @task
    def verificar_previsoes() -> dict:
        try:
            # tentativa mais recente de cada hora: hora que falhou e foi reprocessada conta como ok
            # (mesma regra de sql/final/07_check_qualidade.sql)
            linha = gcp.consultar(f"""
                SELECT COUNTIF(status = 'ok') AS ok, COUNTIF(status = 'erro_api') AS erros,
                       TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(processado_em), MINUTE) AS minutos_desde_ultimo
                FROM (
                  SELECT status, processado_em
                  FROM `{cfg.TABELA_PREVISOES}`
                  WHERE processado_em >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 HOUR)
                  QUALIFY ROW_NUMBER() OVER (PARTITION BY hour ORDER BY processado_em DESC) = 1
                )""")[0]
        except Exception as exc:
            return resultado("previsoes", False, f"{type(exc).__name__}: {exc}")
        chamadas = linha["ok"] + linha["erros"]
        taxa = linha["erros"] / chamadas if chamadas else 0.0
        return resultado("previsoes", taxa <= cfg.MAX_TAXA_ERRO_API,
                         {**linha, "taxa_erro_api": round(taxa, 3)})

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def registrar(verificacoes: list[dict]) -> list[dict]:
        contexto = get_current_context()
        agora = gcp.agora_iso()
        linhas = [{"verificado_em": agora, "execucao": contexto["run_id"], **v} for v in verificacoes]
        for v in verificacoes:
            log.info("%-10s %s  %s", v["componente"], "OK  " if v["ok"] else "FALHA", v["detalhe"])
        gcp.registrar_saude(linhas)
        return verificacoes

    @task
    def alertar(verificacoes: list[dict]) -> None:
        falhas = [v for v in verificacoes if not v["ok"]]
        if falhas:
            gcp.alertar("verificação de saúde falhou", {"falhas": falhas})
            raise AirflowFailException(f"{len(falhas)} verificação(ões) com falha: "
                                       + "; ".join(f"{f['componente']}: {f['detalhe']}" for f in falhas))
        log.info("tudo ok")

    verificacoes = registrar([verificar_api(), verificar_jobs(), verificar_ambiente(), verificar_previsoes()])
    alertar(verificacoes)


btc_monitoramento()
