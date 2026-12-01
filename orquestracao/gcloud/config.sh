# shellcheck shell=bash
#
# config.sh — nomes e utilitários comuns da orquestração. Carregado por todos os scripts:
#   source "$(dirname "$0")/config.sh"
#
# Adaptado dos scripts da aula de Airflow (github.com/Th4uan/pdm-pipeline-mlops): mesma VM com
# Docker Compose, acesso pela porta 8080 só por túnel IAP e DAGs sincronizadas por um bucket.
#
# Qualquer variável abaixo pode ser sobrescrita no ambiente, por exemplo:
#   VM_TYPE=e2-standard-4 bash orquestracao/gcloud/instalar_airflow.sh

set -euo pipefail

# ---------------------------------------------------------------------------
# Projeto: variável PROJECT_ID > gcloud config > DEVSHELL_PROJECT_ID (Cloud Shell)
# ---------------------------------------------------------------------------
PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null || true)}"
PROJECT_ID="${PROJECT_ID:-${DEVSHELL_PROJECT_ID:-}}"

REGION="${REGION:-us-central1}"
ZONE="${ZONE:-us-central1-a}"

# ---------------------------------------------------------------------------
# O que o Airflow orquestra (os mesmos nomes dos scripts do Trabalho 2)
# ---------------------------------------------------------------------------
DATASET="${DATASET:-btc}"
BUCKET="${BUCKET:-${PROJECT_ID}-orquestracao}"   # código do Airflow e DAGs
SERVICO_API="api-volatilidade"
JOB_SIMULADOR="simulador-btc"
JOB_LANCADOR="lancador-dataflow"
ASSINATURA_DATAFLOW="btc-klines-dataflow"
SA_DATAFLOW="sa-dataflow@${PROJECT_ID}.iam.gserviceaccount.com"

# ---------------------------------------------------------------------------
# Ambiente Airflow
# ---------------------------------------------------------------------------
VM_NAME="${VM_NAME:-airflow-btc}"
VM_TYPE="${VM_TYPE:-e2-standard-2}"      # 2 vCPU / 8 GB bastam para o LocalExecutor
VM_DISK_GB="${VM_DISK_GB:-30}"           # pd-standard: não consome a quota SSD_TOTAL_GB
VM_TAG="airflow-btc"
NETWORK="${NETWORK:-default}"
FW_RULE="allow-iap-airflow-btc"
IAP_RANGE="35.235.240.0/20"              # faixa de origem do Identity-Aware Proxy
USAR_NAT="${USAR_NAT:-false}"            # true: VM sem IP externo, saída via Cloud NAT
ROUTER_NAME="airflow-btc-router"
NAT_NAME="airflow-btc-nat"

SA_NAME="${SA_NAME:-airflow-btc}"
SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"

# Versão do Airflow: a mesma da aula. A imagem oficial já traz o provider Google.
AIRFLOW_VERSION="${AIRFLOW_VERSION:-3.1.0}"
AIRFLOW_PYTHON="${AIRFLOW_PYTHON:-3.12}"
AIRFLOW_IMAGE_BASE="${AIRFLOW_IMAGE_BASE:-apache/airflow:${AIRFLOW_VERSION}-python${AIRFLOW_PYTHON}}"
AIRFLOW_IMAGE_PRONTA="${AIRFLOW_IMAGE_PRONTA:-}"

UI_PORT="${UI_PORT:-8080}"

# Caminhos locais: os scripts funcionam a partir de qualquer diretório.
GCLOUD_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ORQ_DIR="$(cd "${GCLOUD_DIR}/.." && pwd)"
REPO_DIR="$(cd "${ORQ_DIR}/.." && pwd)"
AIRFLOW_DIR="${ORQ_DIR}/airflow"

# ---------------------------------------------------------------------------
# Utilitários
# ---------------------------------------------------------------------------
info()  { printf '\n[ %s ] %s\n' "$(date +%H:%M:%S)" "$*"; }
ok()    { printf '  OK    %s\n' "$*"; }
skip()  { printf '  PULA  %s\n' "$*"; }
warn()  { printf '  AVISO %s\n' "$*" >&2; }
erro()  { printf '  ERRO  %s\n' "$*" >&2; exit 1; }

exige_projeto() {
  command -v gcloud >/dev/null 2>&1 || erro "gcloud não encontrado. Rode no Cloud Shell."
  [[ -n "${PROJECT_ID}" ]] || erro "Projeto não definido. Rode: gcloud config set project SEU_PROJECT_ID"
}

vm_existe() {
  gcloud compute instances describe "${VM_NAME}" --zone="${ZONE}" --project="${PROJECT_ID}" >/dev/null 2>&1
}

# Lê o progresso publicado pelo startup script da VM (guest attribute airflow/status).
status_vm() {
  gcloud compute instances get-guest-attributes "${VM_NAME}" \
    --zone="${ZONE}" --project="${PROJECT_ID}" \
    --query-path=airflow/status --format='value(value)' 2>/dev/null || true
}

# Concede um papel no projeto à conta do Airflow, com mensagem clara se faltar permissão.
conceder_no_projeto() {
  gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
    --member="serviceAccount:${SA_EMAIL}" --role="$1" --condition=None --quiet >/dev/null \
    || erro "Não foi possível conceder $1: só o Proprietário do projeto pode dar permissões."
  ok "$1 (projeto)"
}
