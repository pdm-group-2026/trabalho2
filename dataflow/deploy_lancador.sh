#!/usr/bin/env bash
# Publica o lancador-dataflow: um Cloud Run Job que envia o pipeline ao Dataflow (enviar_pipeline.sh).
# É ele que a DAG btc_ligar_ambiente executa para ligar o streaming sem depender do Cloud Shell.
# Uso: bash dataflow/deploy_lancador.sh   (a partir da raiz; o primeiro build leva ~5 min)
# Pré-requisitos: dataflow/lancar.sh rodado uma vez (cria sa-dataflow e o bucket) e a API no ar.
set -euo pipefail
PROJECT="${PROJECT:-pdm-trabalho-508212}"
REGION="${REGION:-us-central1}"
SA_DF="sa-dataflow@$PROJECT.iam.gserviceaccount.com"
SERVICO_API=api-volatilidade

# O job roda com a conta do próprio Dataflow, que já lê o Pub/Sub e grava no BigQuery e no bucket.
# Para ENVIAR um job ela precisa também de:
#   dataflow.developer      criar o job no Dataflow
#   iam.serviceAccountUser  (nela mesma) indicar sa-dataflow como conta dos workers
gcloud projects add-iam-policy-binding "$PROJECT" --member="serviceAccount:$SA_DF" \
  --role=roles/dataflow.developer --condition=None -q >/dev/null \
  || { echo "ERRO ao conceder roles/dataflow.developer: só o Proprietário do projeto pode dar permissões" >&2; exit 1; }
echo "ok: roles/dataflow.developer"
gcloud iam service-accounts add-iam-policy-binding "$SA_DF" --member="serviceAccount:$SA_DF" \
  --role=roles/iam.serviceAccountUser -q >/dev/null \
  || { echo "ERRO ao conceder roles/iam.serviceAccountUser em $SA_DF" >&2; exit 1; }
echo "ok: roles/iam.serviceAccountUser (em $SA_DF)"
# Os workers chamam a API privada com o token de sa-dataflow: papel de invocador no serviço.
gcloud run services add-iam-policy-binding "$SERVICO_API" --region="$REGION" \
  --member="serviceAccount:$SA_DF" --role=roles/run.invoker -q >/dev/null \
  || { echo "ERRO ao liberar a API $SERVICO_API para $SA_DF" >&2; exit 1; }
echo "ok: roles/run.invoker (serviço $SERVICO_API)"

API_URL="$(gcloud run services describe "$SERVICO_API" --region="$REGION" --format='value(status.url)')"
[[ -n "$API_URL" ]] || { echo "ERRO: serviço $SERVICO_API não encontrado (rode bash api/deploy.sh)" >&2; exit 1; }

# --memory=2Gi: importar o Beam e montar o grafo passa dos 512 MB padrão do Cloud Run.
# --max-retries=0: se o envio falhar, o Airflow mostra o erro em vez de tentar de novo sozinho.
gcloud run jobs deploy lancador-dataflow \
  --source dataflow \
  --region="$REGION" \
  --service-account="$SA_DF" \
  --set-env-vars="PROJECT=$PROJECT,REGION=$REGION,API_URL=$API_URL" \
  --memory=2Gi --cpu=1 \
  --task-timeout=15m \
  --max-retries=0
echo "ok: lancador-dataflow publicado. Quem executa é a DAG btc_ligar_ambiente."
