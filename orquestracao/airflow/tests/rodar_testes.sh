#!/usr/bin/env bash
#
# rodar_testes.sh — roda as DAGs de ponta a ponta SEM GCP (nada é criado nem chamado na nuvem).
#
# Cria um venv com Airflow 3.1.0 + provider Google (o mesmo da imagem da VM) e roda o pytest.
# Cloud Run, Dataflow, Vertex AI, Pub/Sub e BigQuery são simulados em tests/test_dags.py.
#
# Uso (de qualquer pasta):
#   bash orquestracao/airflow/tests/rodar_testes.sh
#
# Requer Python 3.12 (o Cloud Shell tem). Com uv, o venv leva ~1 min; com pip, alguns minutos.

set -euo pipefail
cd "$(dirname "$0")/.."

AIRFLOW_VERSION="${AIRFLOW_VERSION:-3.1.0}"
PY="${PY:-python3.12}"
VENV=".venv-testes"
CONSTRAINTS="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.12.txt"

if [[ ! -x "${VENV}/bin/python" ]]; then
  if command -v uv >/dev/null 2>&1; then
    uv venv -q -p 3.12 "${VENV}"
    uv pip install -q -p "${VENV}/bin/python" "apache-airflow==${AIRFLOW_VERSION}" \
      apache-airflow-providers-google pytest --constraint "${CONSTRAINTS}"
  else
    "${PY}" -m venv "${VENV}"
    "${VENV}/bin/pip" install -q "apache-airflow==${AIRFLOW_VERSION}" \
      apache-airflow-providers-google pytest --constraint "${CONSTRAINTS}"
  fi
fi

PYTHONDONTWRITEBYTECODE=1 "${VENV}/bin/python" -m pytest tests -q -p no:cacheprovider "$@"
