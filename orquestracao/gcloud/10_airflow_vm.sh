#!/usr/bin/env bash
#
# 10_airflow_vm.sh — cria o ambiente Airflow: identidade, rede e VM.
#
# O que faz, de forma IDEMPOTENTE (verifica antes de criar):
#   1. conta de serviço airflow-btc só com os papéis que as DAGs usam;
#   2. firewall liberando a VM apenas para o IAP (e, opcionalmente, Cloud NAT);
#   3. envia o código do Airflow (Dockerfile, compose, requirements) para o bucket;
#   4. cria a VM com o startup-script.sh, que instala Docker e sobe o Airflow;
#   5. espera a VM publicar o status "pronto".
#
# O trabalho pesado roda NA VM. Se o Cloud Shell cair durante a espera, rode este
# script de novo: nada é recriado e ele só volta a acompanhar o progresso.
#
# Uso:
#   bash orquestracao/gcloud/10_airflow_vm.sh
#   USAR_NAT=true bash orquestracao/gcloud/10_airflow_vm.sh     # organização bloqueia IP externo
#   REINICIAR=true bash orquestracao/gcloud/10_airflow_vm.sh    # reaplica o código do Airflow na VM existente

source "$(dirname "$0")/config.sh"
exige_projeto
REINICIAR="${REINICIAR:-false}"
ESPERA_MAX_MIN="${ESPERA_MAX_MIN:-20}"

# ---------------------------------------------------------------------------
info "1/5 Conta de serviço ${SA_EMAIL}"
if gcloud iam service-accounts describe "${SA_EMAIL}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  ok "Conta de serviço já existe."
else
  gcloud iam service-accounts create "${SA_NAME}" --project="${PROJECT_ID}" \
    --display-name="Airflow do Trabalho Final"
  ok "Conta de serviço criada. Aguardando propagação..."
  sleep 15
fi

# Papéis no projeto, um por necessidade das DAGs:
#   bigquery.jobUser    rodar consultas (Gold das previsões, conferências, saúde)
#   run.developer       executar os Cloud Run Jobs com parâmetros e ler o estado da API e dos jobs
#   dataflow.developer  ver e cancelar o job de streaming
#   aiplatform.user     ver, publicar e despublicar o modelo no endpoint
#   logging.logWriter   escrever alertas no Cloud Logging
for ROLE in roles/bigquery.jobUser roles/run.developer roles/dataflow.developer \
            roles/aiplatform.user roles/logging.logWriter; do
  conceder_no_projeto "${ROLE}"
done

# Escrita restrita ao dataset do trabalho.
if bq --project_id="${PROJECT_ID}" add-iam-policy-binding \
     --member="serviceAccount:${SA_EMAIL}" --role="roles/bigquery.dataEditor" \
     "${PROJECT_ID}:${DATASET}" >/dev/null 2>&1; then
  ok "roles/bigquery.dataEditor (dataset ${DATASET})"
else
  conceder_no_projeto roles/bigquery.dataEditor
  warn "bigquery.dataEditor concedido no PROJETO (bq sem suporte a IAM de dataset)."
fi

# Chamar a API privada (GET /health) e rebobinar a assinatura do Dataflow antes de lançar o job.
gcloud run services add-iam-policy-binding "${SERVICO_API}" --region="${REGION}" --project="${PROJECT_ID}" \
  --member="serviceAccount:${SA_EMAIL}" --role=roles/run.invoker --quiet >/dev/null \
  && ok "roles/run.invoker (serviço ${SERVICO_API})" \
  || warn "Serviço ${SERVICO_API} não encontrado: a checagem da API vai falhar até o deploy (bash api/deploy.sh)."
gcloud pubsub subscriptions add-iam-policy-binding "${ASSINATURA_DATAFLOW}" --project="${PROJECT_ID}" \
  --member="serviceAccount:${SA_EMAIL}" --role=roles/pubsub.subscriber --quiet >/dev/null \
  && ok "roles/pubsub.subscriber (assinatura ${ASSINATURA_DATAFLOW})" \
  || warn "Assinatura ${ASSINATURA_DATAFLOW} não encontrada (bash pubsub/criar_pubsub.sh)."

gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" \
  --member="serviceAccount:${SA_EMAIL}" --role="roles/storage.objectAdmin" >/dev/null
ok "roles/storage.objectAdmin (gs://${BUCKET})"

# ---------------------------------------------------------------------------
info "2/5 Rede e firewall"
if gcloud compute networks describe "${NETWORK}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  ok "Rede ${NETWORK} existe."
else
  gcloud compute networks create "${NETWORK}" --project="${PROJECT_ID}" --subnet-mode=auto
  ok "Rede ${NETWORK} criada (modo auto)."
fi

if gcloud compute firewall-rules describe "${FW_RULE}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  ok "Firewall ${FW_RULE} existe."
else
  gcloud compute firewall-rules create "${FW_RULE}" --project="${PROJECT_ID}" \
    --network="${NETWORK}" --direction=INGRESS --action=allow \
    --rules=tcp:22,tcp:8080 --source-ranges="${IAP_RANGE}" --target-tags="${VM_TAG}"
  ok "Firewall ${FW_RULE}: portas 22 e 8080 apenas a partir do IAP."
fi

ADDRESS_FLAG=()
if [[ "${USAR_NAT}" == "true" ]]; then
  if ! gcloud compute routers describe "${ROUTER_NAME}" --region="${REGION}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
    gcloud compute routers create "${ROUTER_NAME}" --region="${REGION}" --network="${NETWORK}" --project="${PROJECT_ID}"
  fi
  if ! gcloud compute routers nats describe "${NAT_NAME}" --router="${ROUTER_NAME}" --region="${REGION}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
    gcloud compute routers nats create "${NAT_NAME}" --router="${ROUTER_NAME}" --region="${REGION}" \
      --auto-allocate-nat-external-ips --nat-all-subnet-ip-ranges --project="${PROJECT_ID}"
  fi
  ok "Cloud NAT pronto: a VM sai para a internet sem IP externo."
  ADDRESS_FLAG=(--no-address)
fi

# ---------------------------------------------------------------------------
info "3/5 Enviando o código do Airflow para gs://${BUCKET}/airflow/src"
# --exclude: regex aplicada ao caminho relativo, sempre a partir do início. Sem "^" e sem vírgula de
# propósito: o gcloud lê um valor que começa com "^" e tem outro "^" como "^DELIMITADOR^lista"
# e quebraria a regex (era o que acontecia no script da aula, que só excluía o .env).
gcloud storage rsync --recursive --delete-unmatched-destination-objects \
  --exclude='(dags|tests|\.venv[\w-]*)/|.*__pycache__.*|\.env$' \
  "${AIRFLOW_DIR}" "gs://${BUCKET}/airflow/src"
ok "Código enviado."

# As DAGs vão junto na primeira instalação (depois, use 20_sync_dags.sh).
bash "${GCLOUD_DIR}/20_sync_dags.sh"

# ---------------------------------------------------------------------------
info "4/5 VM ${VM_NAME}"
if vm_existe; then
  ok "VM já existe."
  gcloud compute instances add-metadata "${VM_NAME}" --zone="${ZONE}" --project="${PROJECT_ID}" \
    --metadata-from-file=startup-script="${GCLOUD_DIR}/startup-script.sh" >/dev/null
  ok "Startup script da VM atualizado."
  ESTADO_ANTERIOR="$(status_vm)"
  if [[ "${REINICIAR}" == "true" || "${ESTADO_ANTERIOR}" == erro:* ]]; then
    [[ "${ESTADO_ANTERIOR}" == erro:* ]] && warn "Instalação anterior parou em '${ESTADO_ANTERIOR}': reiniciando a VM."
    gcloud compute instances reset "${VM_NAME}" --zone="${ZONE}" --project="${PROJECT_ID}" --quiet
    ok "VM reiniciada: o startup script roda de novo e reaplica o código do bucket."
    REINICIADA=true
  fi
else
  gcloud compute instances create "${VM_NAME}" \
    --project="${PROJECT_ID}" --zone="${ZONE}" \
    --machine-type="${VM_TYPE}" \
    --image-family=debian-12 --image-project=debian-cloud \
    --boot-disk-size="${VM_DISK_GB}GB" --boot-disk-type=pd-standard \
    --network="${NETWORK}" --tags="${VM_TAG}" \
    --service-account="${SA_EMAIL}" --scopes=cloud-platform \
    --metadata-from-file=startup-script="${GCLOUD_DIR}/startup-script.sh" \
    --metadata="enable-guest-attributes=TRUE,bucket=${BUCKET},projeto=${PROJECT_ID},regiao=${REGION},dataset=${DATASET},airflow-image-base=${AIRFLOW_IMAGE_BASE},airflow-image-pronta=${AIRFLOW_IMAGE_PRONTA}" \
    "${ADDRESS_FLAG[@]}"
  ok "VM criada. A instalação do Airflow roda dentro dela (~8-12 min)."
fi

# ---------------------------------------------------------------------------
info "5/5 Aguardando o Airflow (até ${ESPERA_MAX_MIN} min; pode fechar e rodar de novo)"
INICIO=$(date +%s)
FIM=$(( INICIO + ESPERA_MAX_MIN * 60 ))
ULTIMO=""
while (( $(date +%s) < FIM )); do
  ATUAL="$(status_vm)"
  if [[ "${ATUAL}" != "${ULTIMO}" ]]; then
    printf '  %s  status: %s\n' "$(date +%H:%M:%S)" "${ATUAL:-iniciando-vm}"
    ULTIMO="${ATUAL}"
  fi
  case "${ATUAL}" in
    pronto)
      ok "Airflow no ar."
      info "Próximo passo: bash orquestracao/gcloud/30_abrir_ui.sh  (e Web Preview > porta ${UI_PORT})"
      exit 0 ;;
    erro:*)
      if [[ "${REINICIADA:-false}" == "true" && "${ATUAL}" == "${ESTADO_ANTERIOR}" ]] \
         && (( $(date +%s) - INICIO < 240 )); then
        sleep 15; continue
      fi
      erro "A instalação falhou na fase '${ATUAL#erro:}'. Diagnóstico: bash orquestracao/gcloud/40_status.sh" ;;
  esac
  sleep 15
done
erro "Tempo esgotado sem status 'pronto'. Rode de novo para continuar esperando, ou: bash orquestracao/gcloud/40_status.sh"
