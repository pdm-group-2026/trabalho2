#!/usr/bin/env bash
#
# 20_sync_dags.sh — envia as DAGs do Cloud Shell para o Airflow.
#
# Fluxo (o mesmo do Cloud Composer):
#   orquestracao/airflow/dags/ + sql/final/*.sql  --(este script)-->  gs://${BUCKET}/airflow/dags/
#   gs://${BUCKET}/airflow/dags/  --(VM, a cada 30 s)-->  Airflow
#
# O SQL das DAGs vem de sql/final/ (fonte única): o script copia os arquivos para dags/sql/
# numa pasta temporária antes de enviar. Antes de enviar, confere a sintaxe de cada .py.
#
# Uso:
#   bash orquestracao/gcloud/20_sync_dags.sh

source "$(dirname "$0")/config.sh"
exige_projeto

ORIGEM="$(mktemp -d)"
trap 'rm -rf "${ORIGEM}"' EXIT
cp -R "${AIRFLOW_DIR}/dags/." "${ORIGEM}/"
mkdir -p "${ORIGEM}/sql"
cp "${REPO_DIR}"/sql/final/*.sql "${ORIGEM}/sql/"
find "${ORIGEM}" -name '__pycache__' -type d -prune -exec rm -rf {} +

info "Conferindo a sintaxe das DAGs"
python3 - "${ORIGEM}" <<'PY'
import ast, pathlib, sys
erros = 0
for f in sorted(pathlib.Path(sys.argv[1]).rglob("*.py")):
    try:
        ast.parse(f.read_text(encoding="utf-8"), str(f))
    except SyntaxError as e:
        erros += 1
        print(f"  ERRO  {f.name}:{e.lineno}: {e.msg}")
sys.exit(1 if erros else 0)
PY
ok "Sintaxe ok."

info "Enviando DAGs e SQL -> gs://${BUCKET}/airflow/dags"
gcloud storage rsync --recursive --delete-unmatched-destination-objects \
  "${ORIGEM}" "gs://${BUCKET}/airflow/dags"

gcloud storage ls --recursive "gs://${BUCKET}/airflow/dags/**" 2>/dev/null \
  | sed "s#gs://${BUCKET}/airflow/dags/#  - #"
ok "Enviado. A DAG aparece na UI em até ~1 min (sincronização + leitura do Airflow)."
