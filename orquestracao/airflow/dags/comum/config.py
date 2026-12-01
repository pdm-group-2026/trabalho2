"""Nomes do Trabalho Final usados pelas DAGs: os mesmos dos scripts do Trabalho 2.

Projeto, região, bucket e dataset chegam como variáveis de ambiente AIRFLOW_VAR_* (geradas na VM
a partir dos metadados da instância), com os valores do nosso projeto como padrão.
"""

import os

PROJETO = os.environ.get("AIRFLOW_VAR_PROJETO", "pdm-trabalho-508212")
REGIAO = os.environ.get("AIRFLOW_VAR_REGIAO", "us-central1")
DATASET = os.environ.get("AIRFLOW_VAR_DATASET", "btc")
BUCKET = os.environ.get("AIRFLOW_VAR_BUCKET", f"{PROJETO}-orquestracao")
LOCAL_BQ = "US"  # o dataset btc é multirregião US (as tabelas do T1 e do T2 estão lá)

# Serviços do streaming e do serving (Trabalho 2)
SERVICO_API = "api-volatilidade"                 # Cloud Run (service)
JOB_SIMULADOR = "simulador-btc"                  # Cloud Run Job que publica as velas no Pub/Sub
JOB_LANCADOR = "lancador-dataflow"               # Cloud Run Job que envia o pipeline ao Dataflow
JOB_DATAFLOW = "velas-btc"                       # nome do job de streaming no Dataflow
ASSINATURA_DATAFLOW = "btc-klines-dataflow"
ENDPOINT = "rf-volatilidade-4h-endpoint"         # Vertex AI
MODELO = "rf-volatilidade-4h"
MAQUINA_ENDPOINT = "n1-standard-2"

# Tabelas
TABELA_PREVISOES = f"{PROJETO}.{DATASET}.btc_stream_previsoes"
TABELA_GOLD_PREVISOES = f"{PROJETO}.{DATASET}.btc_gold_previsoes"
TABELA_DESEMPENHO = f"{PROJETO}.{DATASET}.btc_gold_desempenho_diario"
TABELA_SAUDE = f"{PROJETO}.{DATASET}.ops_saude"

# Replay padrão da demo: 26/06/2026, o dia mais agitado do período de teste.
# O aquecimento cobre as 25 horas anteriores: o Dataflow precisa delas para calcular as features.
DEMO_INICIO = "2026-06-26T14:00:00Z"
DEMO_FIM = "2026-06-26T18:00:00Z"
AQUECIMENTO_INICIO = "2026-06-25T13:00:00Z"
AQUECIMENTO_FIM = "2026-06-26T14:00:00Z"

# Ingestão batch (DAG btc_ingestao_binance): velas de 1 minuto da Binance Futures USD-M,
# o mesmo mercado dos trades do Trabalho 1.
SIMBOLO = "BTCUSDT"
TABELA_VELAS = f"{PROJETO}.{DATASET}.btc_klines_1m"
TABELA_STAGING_VELAS = f"{PROJETO}.{DATASET}.staging_klines_1m"
PREFIXO_VELAS = "binance/klines_1m"   # pasta no bucket da orquestração (zona de pouso dos arquivos)
MAX_DIAS_INGESTAO = 120               # trava contra baixar anos por engano

# Limites das verificações de saúde
MAX_TAXA_ERRO_API = 0.2          # mais que 20% de erro_api nas últimas 2 h é alerta
