#!/usr/bin/env bash
#
# 40_status.sh — diagnóstico do ambiente. Primeiro comando a rodar quando algo travar.
#
# Mostra: estado da VM, fase da instalação, últimas linhas do log da VM, DAGs no bucket
# e o que está ligado consumindo crédito (Dataflow e endpoint do Vertex AI).
#
# Uso:
#   bash orquestracao/gcloud/40_status.sh

source "$(dirname "$0")/config.sh"
exige_projeto

info "VM ${VM_NAME}"
if vm_existe; then
  gcloud compute instances describe "${VM_NAME}" --zone="${ZONE}" --project="${PROJECT_ID}" \
    --format='value(status,machineType.basename())' | sed 's|^|  estado e máquina: |'
  printf '  instalação: %s\n' "$(status_vm)"
  info "Últimas linhas do log de instalação (porta serial)"
  gcloud compute instances get-serial-port-output "${VM_NAME}" --zone="${ZONE}" --project="${PROJECT_ID}" 2>/dev/null \
    | grep -E 'startup-script|airflow-setup' | tail -n 15 | sed 's/^/  /' || true
else
  skip "VM não existe."
fi

info "DAGs no bucket"
gcloud storage ls --recursive "gs://${BUCKET}/airflow/dags/**" 2>/dev/null \
  | sed "s#gs://${BUCKET}/airflow/dags/#  - #" || skip "Nenhuma DAG enviada."

info "Ligado agora (consome crédito por hora)"
gcloud dataflow jobs list --region="${REGION}" --project="${PROJECT_ID}" --status=active \
  --format='value(name,state)' 2>/dev/null | sed 's/^/  Dataflow: /' || true
gcloud ai endpoints list --region="${REGION}" --project="${PROJECT_ID}" \
  --format='value(displayName,deployedModels[].id)' 2>/dev/null | sed 's/^/  Endpoint e modelos: /' || true
