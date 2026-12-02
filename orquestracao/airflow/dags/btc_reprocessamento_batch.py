"""btc_reprocessamento_batch — a parte batch das previsões, todo dia às 06:00 UTC.

ha_previsoes -> conferir_features -> gold_previsoes -> gold_desempenho -> checar_qualidade

0. Sem nenhuma previsão gravada ainda (antes da primeira demo), não há o que reprocessar:
   as tarefas seguintes ficam puladas, sem falha.
1. Confere que as 13 features calculadas no stream (estado do Dataflow) são iguais às calculadas
   em batch sobre a fita de velas (view btc_features_da_fita, mesmas regras da Gold do Trabalho 1
   usada no treino; tolerância relativa de 1e-6).
2. Reconstrói a Gold das previsões (previsão x resultado real) e o desempenho por dia.
3. Confere as regras de qualidade.

Idempotente: as duas tabelas Gold são recriadas do zero a partir de btc_stream_previsoes e do
resultado real (btc_trades_gold ou velas de 1 minuto), então rodar de novo não duplica nada.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCheckOperator,
    BigQueryInsertJobOperator,
)
from airflow.sdk import dag, task

from comum import config as cfg
from comum import gcp


@dag(
    dag_id="btc_reprocessamento_batch",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["trabalho-final", "batch"],
    doc_md=__doc__,
)
def btc_reprocessamento_batch():

    @task.short_circuit
    def ha_previsoes() -> bool:
        previstas = gcp.consultar(
            f"SELECT COUNT(*) AS n FROM `{cfg.TABELA_PREVISOES}` WHERE status = 'ok'")[0]["n"]
        return previstas > 0

    conferir_features = BigQueryCheckOperator(
        task_id="conferir_features",
        sql="sql/08_check_features.sql",
        use_legacy_sql=False,
        location=cfg.LOCAL_BQ,
    )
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
    ha_previsoes() >> conferir_features >> gold_previsoes >> gold_desempenho >> checar_qualidade


btc_reprocessamento_batch()
