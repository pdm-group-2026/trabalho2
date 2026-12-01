"""btc_ingestao_binance — ingestão batch diária das velas de 1 minuto da Binance.

dias_pendentes -> baixar_dia (uma tarefa por dia) -> carregar_staging -> atualizar_velas
               -> conferir_velas -> resumo

1. Descobre os dias que faltam na btc_klines_1m (do dia seguinte ao último até ontem) ou usa o
   período pedido nos parâmetros.
2. Para cada dia: baixa o zip do data.binance.vision, confere o SHA-256 com o .CHECKSUM, valida
   as velas e grava o dia em JSON no GCS (gs://BUCKET/binance/klines_1m/), a zona de pouso.
   Dia ainda não publicado pela Binance é pulado; arquivo corrompido ou inválido falha a tarefa
   e nada é carregado.
3. Carrega os arquivos numa tabela de staging e troca os dias na btc_klines_1m numa transação
   (DELETE + INSERT): rodar de novo o mesmo dia não duplica nada.
4. Confere a qualidade no BigQuery e registra o resumo em btc.ops_saude.

Com a fita em dia, o simulador reproduz qualquer dia até ontem (ex.: 30/11/2026) e a demo
prevê horas que o modelo nunca viu.

Parâmetros: {"inicio": "2026-09-01", "fim": "2026-11-30"}; vazios = automático.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta, timezone

import pendulum
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCheckOperator,
    BigQueryInsertJobOperator,
)
from airflow.sdk import Param, dag, get_current_context, task
from airflow.utils.trigger_rule import TriggerRule

from comum import binance
from comum import config as cfg
from comum import gcp

log = logging.getLogger(__name__)


@dag(
    dag_id="btc_ingestao_binance",
    schedule="20 3 * * *",               # todo dia 03:20 UTC: a Binance publica o dia anterior de madrugada
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,                       # o atraso é recuperado por dias_pendentes, não por catchup
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    params={
        "inicio": Param(None, type=["null", "string"],
                        description="Primeiro dia (AAAA-MM-DD); vazio = dia seguinte ao último na fita"),
        "fim": Param(None, type=["null", "string"], description="Último dia (AAAA-MM-DD); vazio = ontem"),
        "max_dias": Param(cfg.MAX_DIAS_INGESTAO, type="integer", minimum=1, maximum=400),
    },
    tags=["trabalho-final", "batch", "ingestao"],
    doc_md=__doc__,
)
def btc_ingestao_binance():

    @task
    def dias_pendentes() -> list[str]:
        params = get_current_context()["params"]
        ontem = datetime.now(timezone.utc).date() - timedelta(days=1)
        fim = min(date.fromisoformat(params["fim"]) if params["fim"] else ontem, ontem)
        if params["inicio"]:
            inicio = date.fromisoformat(params["inicio"])
        else:
            ultimo = gcp.consultar(f"SELECT MAX(DATE(minute)) AS ultimo FROM `{cfg.TABELA_VELAS}`")[0]["ultimo"]
            inicio = ultimo + timedelta(days=1) if ultimo else fim
        dias = [(inicio + timedelta(days=n)).isoformat() for n in range((fim - inicio).days + 1)]
        if len(dias) > params["max_dias"]:
            raise AirflowFailException(f"{len(dias)} dias pedidos ({inicio} a {fim}); o limite é "
                                       f"{params['max_dias']} (parâmetro max_dias).")
        log.info("dias a baixar: %d (%s a %s)", len(dias), dias[0] if dias else "-", dias[-1] if dias else "-")
        return dias                      # lista vazia: nada novo, as tarefas seguintes ficam puladas

    # no máximo 4 downloads ao mesmo tempo: a VM do Airflow tem 2 vCPUs e cada tarefa é um processo
    @task(retries=2, retry_delay=timedelta(minutes=1), max_active_tis_per_dagrun=4,
          map_index_template="{{ dia }}")
    def baixar_dia(dia: str) -> dict:
        get_current_context()["dia"] = dia          # nome da tarefa mapeada na UI
        url = binance.url_do_dia(date.fromisoformat(dia), cfg.SIMBOLO)
        try:
            conteudo = binance.baixar(url)
            checksum = binance.baixar(url + ".CHECKSUM").decode()
        except binance.ArquivoNaoPublicado as exc:
            raise AirflowSkipException(f"a Binance ainda não publicou {exc}") from exc
        binance.conferir_checksum(conteudo, checksum)
        velas = binance.ler_velas(conteudo, date.fromisoformat(dia))
        uri = gcp.gravar_no_gcs(f"{cfg.PREFIXO_VELAS}/{cfg.SIMBOLO}-1m-{dia}.json", binance.para_ndjson(velas))
        log.info("%s: %d velas, checksum ok -> %s", dia, len(velas), uri)
        return {"dia": dia, "uri": uri, "minutos": len(velas)}

    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def carregar_staging(arquivos: list[dict]) -> dict:
        """Uma carga só para todos os dias baixados (dias pulados não entram)."""
        arquivos = sorted(arquivos, key=lambda a: a["dia"])
        linhas = gcp.carregar_json([a["uri"] for a in arquivos], cfg.TABELA_STAGING_VELAS, binance.ESQUEMA_BQ)
        minutos = {a["dia"]: a["minutos"] for a in arquivos}
        if linhas != sum(minutos.values()):
            raise AirflowFailException(f"staging com {linhas} linhas; os arquivos tinham {sum(minutos.values())}")
        return {"minutos_por_dia": minutos, "linhas": linhas}

    atualizar_velas = BigQueryInsertJobOperator(
        task_id="atualizar_velas",
        configuration={"query": {"query": "{% include 'sql/09_ingestao_velas.sql' %}", "useLegacySql": False}},
        location=cfg.LOCAL_BQ,
    )
    conferir_velas = BigQueryCheckOperator(
        task_id="conferir_velas",
        sql="sql/10_check_velas.sql",
        use_legacy_sql=False,
        location=cfg.LOCAL_BQ,
    )

    @task
    def resumo(carga: dict) -> dict:
        minutos = carga["minutos_por_dia"]
        incompletos = {dia: n for dia, n in minutos.items() if n < binance.MINUTOS_POR_DIA}
        if incompletos:
            log.warning("dias com minutos faltando (sem negociação na Binance): %s", incompletos)
        final = {"dias": len(minutos), "de": min(minutos), "ate": max(minutos),
                 "velas": carga["linhas"], "dias_incompletos": incompletos}
        log.info("INGESTÃO: %s", final)
        gcp.registrar_saude([{
            "verificado_em": gcp.agora_iso(), "execucao": get_current_context()["run_id"],
            "componente": "ingestao", "ok": True, "detalhe": str(final)}])
        return final

    carga = carregar_staging(baixar_dia.expand(dia=dias_pendentes()))
    carga >> atualizar_velas >> conferir_velas >> resumo(carga)


btc_ingestao_binance()
