"""Ambiente de teste das DAGs: Airflow 3.1 com SQLite temporário e GCP simulado (nada vai à nuvem).

Rode com:  bash orquestracao/airflow/tests/rodar_testes.sh
"""

import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

AIRFLOW_DIR = Path(__file__).resolve().parents[1]
REPO_DIR = AIRFLOW_DIR.parents[1]
TMP = Path(tempfile.mkdtemp(prefix="airflow-btc-"))
DAGS = TMP / "dags"

os.environ.update({
    "AIRFLOW_HOME": str(TMP / "home"),
    "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
    "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{TMP / 'airflow.db'}",
    "AIRFLOW__CORE__DAGS_FOLDER": str(DAGS),
    "AIRFLOW_VAR_PROJETO": "proj-teste",
    "AIRFLOW_VAR_REGIAO": "us-central1",
    "AIRFLOW_VAR_DATASET": "btc",
})

# A pasta de DAGs montada como o 20_sync_dags.sh envia: dags/ + sql/final/*.sql em dags/sql/
shutil.copytree(AIRFLOW_DIR / "dags", DAGS, ignore=shutil.ignore_patterns("__pycache__"))
(DAGS / "sql").mkdir(exist_ok=True)
for arquivo in (REPO_DIR / "sql" / "final").glob("*.sql"):
    shutil.copy(arquivo, DAGS / "sql")
sys.path.insert(0, str(DAGS))  # na VM: PYTHONPATH=/opt/airflow/dags

subprocess.run([sys.executable, "-m", "airflow", "db", "migrate"], check=True,
               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

_BAG = None


def bag():
    global _BAG
    if _BAG is None:
        from airflow.dag_processing.bundles.manager import DagBundlesManager
        from airflow.models.dagbag import DagBag, sync_bag_to_db

        _BAG = DagBag(str(DAGS), include_examples=False)
        assert not _BAG.import_errors, _BAG.import_errors
        DagBundlesManager().sync_bundles_to_db()
        sync_bag_to_db(_BAG, "dags-folder", None)  # Airflow 3: dag.test exige a DAG serializada
    return _BAG


def carregar_dag(dag_id):
    dag = bag().dags[dag_id]
    for t in dag.tasks:
        t.retries = 0  # no teste uma falha é final; na VM há retries
    return dag


def rodar(dag, **conf):
    """Executa a DAG no próprio processo e devolve {task_id: estado}; tarefa mapeada: task_id[índice]."""
    padroes = {k: dag.params[k] for k in dag.params}
    dr = dag.test(run_conf={**padroes, **conf})
    return {ti.task_id if ti.map_index < 0 else f"{ti.task_id}[{ti.map_index}]": str(ti.state)
            for ti in dr.get_task_instances()}


@pytest.fixture
def bq(monkeypatch):
    """Operadores de BigQuery sem BigQuery: guardam o SQL já renderizado (o include precisa funcionar)."""
    from airflow.providers.google.cloud.operators import bigquery as op

    executados = []
    monkeypatch.setattr(op.BigQueryInsertJobOperator, "execute",
                        lambda self, context: executados.append((self.task_id, self.configuration["query"]["query"])))
    monkeypatch.setattr(op.BigQueryCheckOperator, "execute",
                        lambda self, context: executados.append((self.task_id, self.sql)))
    return executados
