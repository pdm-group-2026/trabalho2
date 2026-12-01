#!/usr/bin/env bash
#
# 30_abrir_ui.sh — abre a interface do Airflow pelo Cloud Shell.
#
# Cria um túnel IAP da porta 8080 da VM para localhost:8080 do Cloud Shell. Não usa
# SSH e não expõe a VM à internet.
# Com o túnel aberto: Web Preview (ícone no topo do Cloud Shell) > Preview on port 8080.
#
# O túnel fica em primeiro plano: deixe esta aba rodando e use outra aba do Cloud Shell
# para os demais comandos. Se a sessão cair, rode de novo.
#
# Uso:
#   bash orquestracao/gcloud/30_abrir_ui.sh
#   UI_PORT=8081 bash orquestracao/gcloud/30_abrir_ui.sh   # se a 8080 do Cloud Shell estiver ocupada

source "$(dirname "$0")/config.sh"
exige_projeto

vm_existe || erro "VM ${VM_NAME} não existe. Rode: bash orquestracao/gcloud/instalar_airflow.sh"
ESTADO="$(status_vm)"
[[ "${ESTADO}" == "pronto" ]] || warn "Status da VM: '${ESTADO:-desconhecido}'. A UI pode ainda não responder."

cat <<MSG

  Túnel: VM ${VM_NAME}:8080  ->  Cloud Shell localhost:${UI_PORT}

  1. Clique em Web Preview (ícone de olho/tela no topo do Cloud Shell).
  2. "Preview on port ${UI_PORT}" (ou "Change port" e digite ${UI_PORT}).
  3. A UI do Airflow abre em outra aba, sem login.

  Ctrl+C encerra o túnel (o Airflow continua rodando na VM).

MSG

exec gcloud compute start-iap-tunnel "${VM_NAME}" 8080 \
  --local-host-port="localhost:${UI_PORT}" \
  --zone="${ZONE}" --project="${PROJECT_ID}"
