#!/usr/bin/env bash
#
# 00_setup.sh — pré-condições do projeto para a orquestração do Trabalho Final.
#
# O que faz, de forma IDEMPOTENTE:
#   1. confere o faturamento;
#   2. habilita as APIs usadas pelo Airflow e pelas DAGs;
#   3. cria o bucket da orquestração (código do Airflow e DAGs);
#   4. cria as tabelas do Trabalho Final no BigQuery (previsões e saúde), se faltarem;
#   5. mostra o que está ligado e consumindo crédito (Dataflow e endpoint do Vertex AI).
#
# Uso (Cloud Shell, a partir da raiz do repositório):
#   bash orquestracao/gcloud/00_setup.sh

source "$(dirname "$0")/config.sh"
exige_projeto

info "Configuração"
printf '  Projeto ...... %s\n' "${PROJECT_ID}"
printf '  Região ....... %s\n' "${REGION}"
printf '  Bucket ....... gs://%s\n' "${BUCKET}"
printf '  Dataset ...... %s\n' "${DATASET}"

# ---------------------------------------------------------------------------
info "1/5 Faturamento"
BILLING="$(gcloud billing projects describe "${PROJECT_ID}" --format='value(billingEnabled)' 2>/dev/null || true)"
if [[ "${BILLING}" == "True" ]]; then
  ok "Faturamento ativo."
else
  warn "Não foi possível confirmar o faturamento (resultado: '${BILLING:-vazio}')."
fi

# ---------------------------------------------------------------------------
info "2/5 APIs (a primeira habilitação do Compute leva ~1 min)"
gcloud services enable \
  compute.googleapis.com iap.googleapis.com run.googleapis.com dataflow.googleapis.com \
  aiplatform.googleapis.com bigquery.googleapis.com storage.googleapis.com \
  logging.googleapis.com pubsub.googleapis.com cloudbuild.googleapis.com \
  --project="${PROJECT_ID}"
ok "APIs habilitadas."

# ---------------------------------------------------------------------------
info "3/5 Bucket da orquestração"
if gcloud storage buckets describe "gs://${BUCKET}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  ok "gs://${BUCKET} já existe."
else
  gcloud storage buckets create "gs://${BUCKET}" \
    --project="${PROJECT_ID}" --location="${REGION}" \
    --uniform-bucket-level-access --public-access-prevention
  ok "gs://${BUCKET} criado em ${REGION}."
fi

# ---------------------------------------------------------------------------
info "4/5 Tabelas do Trabalho Final no BigQuery"
for SQL in 01_tabela_previsoes.sql 06_tabela_saude.sql 11_view_features_da_fita.sql; do
  bq --project_id="${PROJECT_ID}" query --use_legacy_sql=false --quiet \
    < "${REPO_DIR}/sql/final/${SQL}" >/dev/null
  ok "sql/final/${SQL}"
done

# ---------------------------------------------------------------------------
info "5/5 O que está ligado agora (consome crédito por hora)"
JOBS="$(gcloud dataflow jobs list --region="${REGION}" --project="${PROJECT_ID}" --status=active \
  --format='value(name)' 2>/dev/null || true)"
if [[ -n "${JOBS}" ]]; then warn "Dataflow ativo: ${JOBS}"; else ok "Nenhum job do Dataflow ativo."; fi
ENDPOINT_ID="$(gcloud ai endpoints list --region="${REGION}" --project="${PROJECT_ID}" \
  --filter="display_name=rf-volatilidade-4h-endpoint" --format='value(name.basename())' 2>/dev/null | head -1 || true)"
if [[ -n "${ENDPOINT_ID}" ]]; then
  MODELOS="$(gcloud ai endpoints describe "${ENDPOINT_ID}" --region="${REGION}" --project="${PROJECT_ID}" \
    --format='value(deployedModels[].id)' 2>/dev/null || true)"
  if [[ -n "${MODELOS}" ]]; then warn "Endpoint com modelo implantado (cobra por hora)."; else ok "Endpoint sem modelo implantado."; fi
fi

info "Pronto. Próximo passo: bash orquestracao/gcloud/10_airflow_vm.sh"
