"""As DAGs do Trabalho Final de ponta a ponta, com o GCP simulado.

1. Todas as DAGs carregam no Airflow 3.1 sem erro de importação.
2. comum/gcp.py monta os pedidos certos para Cloud Run, Dataflow e BigQuery (clientes falsos,
   mas as mensagens protobuf são as reais: um campo com nome errado quebra o teste).
3. As DAGs rodam de verdade (dag.test) com o GCP falso: caminho feliz e falhas controladas.
"""

from datetime import datetime, timezone

import pytest
from conftest import bag, carregar_dag, rodar
from google.cloud import bigquery, dataflow_v1beta3, run_v2

from comum import gcp

DAGS = {"btc_demo_ponta_a_ponta", "btc_monitoramento", "btc_reprocessamento_batch",
        "btc_ligar_ambiente", "btc_desligar_ambiente", "btc_ingestao_binance"}


def test_todas_as_dags_carregam():
    assert set(bag().dags) >= DAGS


# ---------- 2. comum/gcp.py com clientes falsos ----------

class OperacaoFalsa:
    def __init__(self, execucao):
        self.execucao = execucao

    def result(self, timeout=None):
        return self.execucao


def test_executar_job_manda_as_variaveis_e_espera(monkeypatch):
    pedidos = []

    class JobsFalso:
        def run_job(self, request):
            pedidos.append(request)
            return OperacaoFalsa(run_v2.Execution(
                name="projects/p/locations/us-central1/jobs/simulador-btc/executions/sim-1", succeeded_count=1))

    monkeypatch.setattr(run_v2, "JobsClient", JobsFalso)
    resumo = gcp.executar_job("simulador-btc", env={"INICIO": "2026-06-26T14:00:00Z", "VELOCIDADE": 120})
    assert resumo["execucao"] == "sim-1" and resumo["concluidas"] == 1
    pedido = pedidos[0]
    assert pedido.name == "projects/proj-teste/locations/us-central1/jobs/simulador-btc"
    env = {v.name: v.value for v in pedido.overrides.container_overrides[0].env}
    assert env == {"INICIO": "2026-06-26T14:00:00Z", "VELOCIDADE": "120"}


def test_executar_job_falha_quando_a_execucao_falha(monkeypatch):
    class JobsFalso:
        def run_job(self, request):
            return OperacaoFalsa(run_v2.Execution(name="x/executions/e", failed_count=1))

    monkeypatch.setattr(run_v2, "JobsClient", JobsFalso)
    with pytest.raises(RuntimeError, match="falha"):
        gcp.executar_job("simulador-btc")


def test_ultima_execucao_e_a_mais_recente(monkeypatch):
    def execucao(nome, hora):
        criada = datetime(2026, 12, 1, hora, tzinfo=timezone.utc)
        return run_v2.Execution(name=f"x/executions/{nome}", create_time=criada)

    class ExecucoesFalso:
        def list_executions(self, parent):
            assert parent.endswith("/jobs/simulador-btc")
            return [execucao("antiga", 8), execucao("nova", 10), execucao("meio", 9)]

    monkeypatch.setattr(run_v2, "ExecutionsClient", ExecucoesFalso)
    assert gcp.ultima_execucao("simulador-btc")["execucao"] == "nova"


def test_estado_api(monkeypatch):
    class ServicosFalso:
        def get_service(self, name):
            assert name == "projects/proj-teste/locations/us-central1/services/api-volatilidade"
            return run_v2.Service(
                uri="https://api.exemplo", latest_ready_revision=f"{name}/revisions/api-00007",
                terminal_condition=run_v2.Condition(state=run_v2.Condition.State.CONDITION_SUCCEEDED))

    monkeypatch.setattr(run_v2, "ServicesClient", ServicosFalso)
    assert gcp.estado_api() == {"url": "https://api.exemplo", "pronto": True, "revisao": "api-00007", "mensagem": ""}


def test_job_dataflow_ativo_e_cancelamento(monkeypatch):
    pedidos = []

    class DataflowFalso:
        def list_jobs(self, request):
            pedidos.append(request)
            return [dataflow_v1beta3.Job(name="outro", id="j0"),
                    dataflow_v1beta3.Job(name="velas-btc", id="j1",
                                         current_state=dataflow_v1beta3.JobState.JOB_STATE_RUNNING)]

        def update_job(self, request):
            pedidos.append(request)

    monkeypatch.setattr(dataflow_v1beta3, "JobsV1Beta3Client", DataflowFalso)
    assert gcp.job_dataflow_ativo() == {"id": "j1", "estado": "JOB_STATE_RUNNING", "rodando": True}
    assert pedidos[0].filter == dataflow_v1beta3.ListJobsRequest.Filter.ACTIVE
    gcp.cancelar_dataflow("j1")
    assert pedidos[1].job.requested_state == dataflow_v1beta3.JobState.JOB_STATE_CANCELLED


def test_consultar_passa_parametros_tipados(monkeypatch):
    capturado = {}

    class Resultado:
        def result(self):
            return [{"horas": 4}]

    class ClienteFalso:
        def __init__(self, project=None, location=None):
            capturado["local"] = location

        def query(self, sql, job_config):
            capturado["params"] = {p.name: p.type_ for p in job_config.query_parameters}
            return Resultado()

    monkeypatch.setattr(bigquery, "Client", ClienteFalso)
    linhas = gcp.consultar("SELECT 1", {"desde": datetime(2026, 12, 1, tzinfo=timezone.utc), "n": 3, "s": "x"})
    assert linhas == [{"horas": 4}] and capturado["local"] == "US"
    assert capturado["params"] == {"desde": "TIMESTAMP", "n": "INT64", "s": "STRING"}


# ---------- 3. DAGs rodando com o GCP falso ----------

class GcpFalso:
    """Estado do 'GCP' durante um teste de DAG."""

    def __init__(self):
        self.api_pronta, self.health_ok = True, True
        self.dataflow = {"id": "j1", "estado": "JOB_STATE_RUNNING", "rodando": True}
        self.modelos = ["4242"]
        self.ultima = {"execucao": "simulador-btc-x", "concluidas": 1, "falhas": 0}
        self.metricas_2h = {"ok": 10, "erros": 0, "minutos_desde_ultimo": 3}
        self.previsoes_ok = 12
        self.jobs, self.saude, self.alertas, self.chamadas = [], [], [], []

    def instalar(self, monkeypatch):
        monkeypatch.setattr(gcp, "estado_api", lambda: {
            "url": "https://api.exemplo", "pronto": self.api_pronta, "revisao": "api-00007", "mensagem": ""})
        monkeypatch.setattr(gcp, "chamar_health", lambda url: {"ok": self.health_ok, "http": 200, "latencia_ms": 80})
        monkeypatch.setattr(gcp, "job_dataflow_ativo", lambda nome="velas-btc": self.dataflow)
        monkeypatch.setattr(gcp, "modelos_no_endpoint", lambda: list(self.modelos))
        monkeypatch.setattr(gcp, "ultima_execucao", lambda nome: self.ultima)
        monkeypatch.setattr(gcp, "executar_job", self.executar_job)
        monkeypatch.setattr(gcp, "consultar", self.consultar)
        monkeypatch.setattr(gcp, "registrar_saude", self.saude.extend)
        monkeypatch.setattr(gcp, "alertar", lambda msg, det: self.alertas.append((msg, det)))
        monkeypatch.setattr(gcp, "publicar_modelo", lambda: self.chamadas.append("publicar") or "publicado")
        monkeypatch.setattr(gcp, "despublicar_modelos", lambda: self.chamadas.append("despublicar") or 1)
        monkeypatch.setattr(gcp, "rebobinar_assinatura", lambda: self.chamadas.append("rebobinar"))
        monkeypatch.setattr(gcp, "cancelar_dataflow", lambda job_id: self.chamadas.append(f"cancelar {job_id}"))
        return self

    def executar_job(self, nome, env=None, timeout_s=3600):
        self.jobs.append((nome, env))
        if nome == "lancador-dataflow":
            self.dataflow = {"id": "j2", "estado": "JOB_STATE_RUNNING", "rodando": True}
        return {"execucao": f"{nome}-1", "concluidas": 1, "falhas": 0}

    def consultar(self, sql, parametros=None):
        if "COUNT(DISTINCT hour)" in sql:          # sensor da demo: todas as horas já chegaram
            horas = int((parametros["fim"] - parametros["inicio"]).total_seconds() // 3600)
            return [{"horas": horas, "previstas": horas, "erros": 0}]
        if "TIMESTAMP_DIFF" in sql:                # monitoramento: erros nas últimas 2 h
            return [dict(self.metricas_2h)]
        if "COUNT(*) AS n" in sql:                 # reprocessamento: há previsões?
            return [{"n": self.previsoes_ok}]
        if "SUM(acertou)" in sql:                  # resumo da demo
            return [{"previstas": 4, "acertos": 3, "com_resultado": 4,
                     "latencia_media_ms": 450, "latencia_max_ms": 900}]
        raise AssertionError(f"consulta inesperada: {sql}")


@pytest.fixture
def nuvem(monkeypatch):
    return GcpFalso().instalar(monkeypatch)


def test_demo_ponta_a_ponta(nuvem, bq):
    estados = rodar(carregar_dag("btc_demo_ponta_a_ponta"), inicio="2026-06-26T14:00:00Z",
                    fim="2026-06-26T18:00:00Z", velocidade=240)
    assert set(estados.values()) == {"success"}, estados
    assert nuvem.jobs == [("simulador-btc", {"INICIO": "2026-06-26T14:00:00Z", "FIM": "2026-06-26T18:00:00Z",
                                             "VELOCIDADE": 240})]
    sql = dict(bq)
    assert "CREATE OR REPLACE TABLE `btc.btc_gold_previsoes`" in sql["gold_previsoes"]
    assert "btc_gold_desempenho_diario" in sql["gold_desempenho"]
    assert "uma_linha_por_hora" in sql["checar_qualidade"]
    assert nuvem.saude[-1]["componente"] == "demo" and nuvem.saude[-1]["ok"] is True


def test_demo_nao_dispara_o_simulador_sem_modelo(nuvem, bq):
    nuvem.modelos = []
    estados = rodar(carregar_dag("btc_demo_ponta_a_ponta"))
    assert estados["checar_endpoint"] == "failed"
    assert estados["disparar_simulador"] == "upstream_failed"
    assert nuvem.jobs == [] and bq == []


def test_demo_recusa_periodo_invalido(nuvem, bq):
    estados = rodar(carregar_dag("btc_demo_ponta_a_ponta"), inicio="2026-06-26T14:30:00Z")
    assert estados["disparar_simulador"] == "failed" and nuvem.jobs == []


def test_monitoramento_tudo_ok(nuvem):
    estados = rodar(carregar_dag("btc_monitoramento"))
    assert set(estados.values()) == {"success"}, estados
    assert {linha["componente"] for linha in nuvem.saude} == {"api", "jobs", "ambiente", "previsoes"}
    assert all(linha["ok"] for linha in nuvem.saude) and nuvem.alertas == []


def test_monitoramento_alerta_dataflow_sem_modelo_e_api_fora(nuvem):
    nuvem.modelos, nuvem.health_ok = [], False
    estados = rodar(carregar_dag("btc_monitoramento"))
    assert estados["registrar"] == "success" and estados["alertar"] == "failed", estados
    falhas = {linha["componente"] for linha in nuvem.saude if not linha["ok"]}
    assert falhas == {"api", "ambiente"}
    assert len(nuvem.alertas) == 1


def test_monitoramento_alerta_job_com_falha(nuvem, monkeypatch):
    def ultima(nome):
        if nome == "lancador-dataflow":
            return {"execucao": "lancador-dataflow-x", "concluidas": 0, "falhas": 1}
        return nuvem.ultima
    monkeypatch.setattr(gcp, "ultima_execucao", ultima)
    estados = rodar(carregar_dag("btc_monitoramento"))
    assert estados["alertar"] == "failed"
    jobs = [linha for linha in nuvem.saude if linha["componente"] == "jobs"][0]
    assert jobs["ok"] is False and "lancador-dataflow-x" in jobs["detalhe"]


def test_monitoramento_ambiente_desligado_nao_e_alerta(nuvem):
    nuvem.modelos, nuvem.dataflow = [], None      # tudo desligado de propósito: sem custo, sem alerta
    estados = rodar(carregar_dag("btc_monitoramento"))
    assert estados["alertar"] == "success", estados


def test_monitoramento_alerta_muitos_erros_da_api(nuvem):
    nuvem.metricas_2h = {"ok": 6, "erros": 4, "minutos_desde_ultimo": 1}
    estados = rodar(carregar_dag("btc_monitoramento"))
    assert estados["alertar"] == "failed"
    assert [linha for linha in nuvem.saude if linha["componente"] == "previsoes"][0]["ok"] is False


def test_ligar_ambiente(nuvem):
    nuvem.dataflow, nuvem.modelos = None, []
    estados = rodar(carregar_dag("btc_ligar_ambiente"), inicio="2026-06-25T13:00:00Z", fim="2026-06-26T14:00:00Z")
    assert set(estados.values()) == {"success"}, estados
    assert [nome for nome, _ in nuvem.jobs] == ["lancador-dataflow", "simulador-btc"]
    assert nuvem.jobs[1][1]["VELOCIDADE"] == 240
    assert {"publicar", "rebobinar"} <= set(nuvem.chamadas)


def test_ligar_ambiente_nao_relanca_job_ativo(nuvem):
    estados = rodar(carregar_dag("btc_ligar_ambiente"), aquecer=False)
    assert set(estados.values()) == {"success"}, estados
    assert nuvem.jobs == [] and "rebobinar" not in nuvem.chamadas


def test_ligar_ambiente_espera_job_antigo_encerrar(nuvem):
    nuvem.dataflow = {"id": "j0", "estado": "JOB_STATE_CANCELLING", "rodando": False}
    estados = rodar(carregar_dag("btc_ligar_ambiente"))
    assert estados["lancar_dataflow"] == "failed" and estados["aquecer_estado"] == "upstream_failed"
    assert nuvem.jobs == []


def test_desligar_exige_confirmacao(nuvem):
    estados = rodar(carregar_dag("btc_desligar_ambiente"))
    assert estados["conferir_confirmacao"] == "failed" and nuvem.chamadas == []


def test_desligar_ambiente(nuvem):
    estados = rodar(carregar_dag("btc_desligar_ambiente"), confirmar=True)
    assert set(estados.values()) == {"success"}, estados
    assert set(nuvem.chamadas) == {"cancelar j1", "despublicar"}
    assert nuvem.saude[-1]["componente"] == "ambiente"


def test_reprocessamento_batch(nuvem, bq):
    estados = rodar(carregar_dag("btc_reprocessamento_batch"))
    assert set(estados.values()) == {"success"}, estados
    assert [tarefa for tarefa, _ in bq] == [
        "conferir_features", "gold_previsoes", "gold_desempenho", "checar_qualidade"]


def test_reprocessamento_sem_previsoes_so_pula(nuvem, bq):
    nuvem.previsoes_ok = 0                     # antes da primeira demo
    estados = rodar(carregar_dag("btc_reprocessamento_batch"))
    assert estados["ha_previsoes"] == "success"
    assert {estados[t] for t in ("conferir_features", "gold_previsoes", "checar_qualidade")} == {"skipped"}
    assert bq == []
