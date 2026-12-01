#!/usr/bin/env bash
#
# 99_remover_airflow.sh — remove o ambiente Airflow (depois da apresentação).
#
# Remove: VM, firewall do IAP, Cloud Router/NAT (se criados) e gs://${BUCKET}/airflow/.
# Mantém: conta de serviço (custo zero; REMOVER_SA=true apaga) e tudo do BigQuery.
#
# Antes, desligue o Dataflow e o endpoint: DAG btc_desligar_ambiente ou
#   bash dataflow/parar.sh && bash vertex/desligar_endpoint.sh
#
# Uso:
#   bash orquestracao/gcloud/99_remover_airflow.sh

source "$(dirname "$0")/config.sh"
exige_projeto
REMOVER_SA="${REMOVER_SA:-false}"

info "Removendo a VM ${VM_NAME}"
if vm_existe; then
  gcloud compute instances delete "${VM_NAME}" --zone="${ZONE}" --project="${PROJECT_ID}" --quiet
  ok "VM removida."
else
  skip "VM não existe."
fi

info "Removendo rede auxiliar"
if gcloud compute firewall-rules describe "${FW_RULE}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  gcloud compute firewall-rules delete "${FW_RULE}" --project="${PROJECT_ID}" --quiet
  ok "Firewall ${FW_RULE} removido."
else
  skip "Firewall ${FW_RULE} não existe."
fi
if gcloud compute routers describe "${ROUTER_NAME}" --region="${REGION}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  gcloud compute routers delete "${ROUTER_NAME}" --region="${REGION}" --project="${PROJECT_ID}" --quiet
  ok "Cloud Router/NAT removidos."
fi

info "Removendo gs://${BUCKET}/airflow/"
if gcloud storage ls "gs://${BUCKET}/airflow/" >/dev/null 2>&1; then
  gcloud storage rm --recursive "gs://${BUCKET}/airflow/"
  ok "Código e DAGs removidos do bucket."
else
  skip "Nada em gs://${BUCKET}/airflow/."
fi

if [[ "${REMOVER_SA}" == "true" ]]; then
  gcloud iam service-accounts delete "${SA_EMAIL}" --project="${PROJECT_ID}" --quiet
  ok "Conta de serviço removida."
fi

info "Ainda ligado (confira):"
gcloud dataflow jobs list --region="${REGION}" --project="${PROJECT_ID}" --status=active \
  --format='value(name)' 2>/dev/null | sed 's/^/  Dataflow: /' || true
