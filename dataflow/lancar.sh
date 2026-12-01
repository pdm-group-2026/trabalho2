#!/usr/bin/env bash
# Cria a conta de serviço do Dataflow (se preciso) e lança o job de streaming.
# Trabalho Final: o job também calcula as features de cada hora e chama a API no Cloud Run.
# Uso: bash dataflow/lancar.sh   (a partir da raiz, com o venv ativo e o requirements instalado)
#      Pelo Airflow, o mesmo envio roda no Cloud Run Job lancador-dataflow (deploy_lancador.sh).
#      SEM_API=true bash dataflow/lancar.sh   -> só Bronze e Silver, como no Trabalho 2
set -euo pipefail
PROJECT="${PROJECT:-pdm-trabalho-508212}"
REGION="${REGION:-us-central1}"
SA_DF="sa-dataflow@$PROJECT.iam.gserviceaccount.com"
SERVICO_API=api-volatilidade

gcloud storage buckets describe "gs://$PROJECT-dataflow" >/dev/null 2>&1 || \
  gcloud storage buckets create "gs://$PROJECT-dataflow" --location="$REGION"

if ! gcloud iam service-accounts describe "$SA_DF" >/dev/null 2>&1; then
  gcloud iam service-accounts create sa-dataflow --display-name="Pipeline Dataflow"
  sleep 10  # o IAM leva alguns segundos para enxergar uma conta nova
fi
for ROLE in roles/dataflow.worker roles/pubsub.subscriber roles/pubsub.viewer \
            roles/bigquery.dataEditor roles/storage.objectAdmin; do
  gcloud projects add-iam-policy-binding "$PROJECT" --member="serviceAccount:$SA_DF" \
    --role="$ROLE" --condition=None -q >/dev/null || { echo "ERRO ao conceder $ROLE: só o Proprietário do projeto pode dar permissões" >&2; exit 1; }; echo "ok: $ROLE"
done

API_URL=""
if [[ "${SEM_API:-false}" != "true" ]]; then
  # O worker chama a API privada com o próprio token: precisa do papel de invocador no serviço.
  gcloud run services add-iam-policy-binding "$SERVICO_API" --region="$REGION" \
    --member="serviceAccount:$SA_DF" --role=roles/run.invoker -q >/dev/null \
    || { echo "ERRO ao liberar a API para $SA_DF: só o Proprietário do projeto pode dar permissões" >&2; exit 1; }
  echo "ok: roles/run.invoker no serviço $SERVICO_API"
  API_URL="$(gcloud run services describe "$SERVICO_API" --region="$REGION" --format='value(status.url)')"
  [[ -n "$API_URL" ]] || { echo "ERRO: serviço $SERVICO_API não encontrado (rode bash api/deploy.sh)" >&2; exit 1; }
  # Tabela de destino das previsões (não faz nada se já existir)
  bq query --use_legacy_sql=false --quiet < sql/final/01_tabela_previsoes.sql >/dev/null
  echo "ok: tabela btc.btc_stream_previsoes"
fi

# descarta mensagens antigas antes de começar
gcloud pubsub subscriptions seek btc-klines-dataflow --time="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# os argumentos do job ficam em um lugar só (o mesmo script roda no Cloud Run Job lancador-dataflow)
PROJECT="$PROJECT" REGION="$REGION" API_URL="$API_URL" bash dataflow/enviar_pipeline.sh
echo "job velas-btc enviado. Acompanhe: https://console.cloud.google.com/dataflow/jobs?project=$PROJECT"
