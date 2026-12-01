#!/usr/bin/env bash
# Envia o pipeline ao Dataflow com os argumentos do projeto e termina: o job de streaming
# continua rodando na nuvem. É o único lugar com esses argumentos; quem usa:
#   - dataflow/lancar.sh        no Cloud Shell (depois de preparar contas, tabela e assinatura);
#   - lancador-dataflow         Cloud Run Job disparado pelo Airflow (DAG btc_ligar_ambiente).
#
# Variáveis: PROJECT (obrigatória), REGION, DATASET, API_URL (vazia = só Bronze e Silver,
# como no Trabalho 2), PYTHON (o interpretador com o apache-beam instalado).
#
# "exec python pipeline.py": o pipeline precisa rodar como __main__ para o Beam empacotar as
# funções e classes junto com o job (save_main_session). Importado como módulo, os workers
# não encontrariam o código.
set -euo pipefail
cd "$(dirname "$0")"
: "${PROJECT:?defina PROJECT}"
REGION="${REGION:-us-central1}"
DATASET="${DATASET:-btc}"
SA_DF="sa-dataflow@$PROJECT.iam.gserviceaccount.com"

ARGS_API=()
if [[ -n "${API_URL:-}" ]]; then
  ARGS_API=(--api_url="$API_URL" --tabela_previsoes="$PROJECT:$DATASET.btc_stream_previsoes")
  echo "ramo de previsão ligado: $API_URL"
else
  echo "API_URL vazia: job só com Bronze e Silver"
fi

exec "${PYTHON:-python}" pipeline.py \
  --runner=DataflowRunner \
  --project="$PROJECT" --region="$REGION" \
  --job_name=velas-btc \
  --temp_location="gs://$PROJECT-dataflow/temp" \
  --staging_location="gs://$PROJECT-dataflow/staging" \
  --service_account_email="$SA_DF" \
  --machine_type=e2-standard-2 --max_num_workers=1 \
  --subscription="projects/$PROJECT/subscriptions/btc-klines-dataflow" \
  --tabela_bronze="$PROJECT:$DATASET.btc_stream_bronze" \
  --tabela_silver="$PROJECT:$DATASET.btc_stream_silver" \
  "${ARGS_API[@]}" "$@"   # "$@": ajustes extras, ex.: --dry_run=True para só montar o job
