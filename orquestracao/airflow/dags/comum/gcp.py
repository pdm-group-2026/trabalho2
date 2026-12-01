"""Acesso ao GCP usado pelas DAGs: Cloud Run, Dataflow, Vertex AI, Pub/Sub, Cloud Storage e BigQuery.

Cada função faz uma coisa só e devolve dados simples (dict, str, int), que podem ir para o XCom.
As credenciais vêm da conta de serviço da VM do Airflow (airflow-btc), pelo servidor de metadados.
"""

from __future__ import annotations

import logging
import time
from datetime import datetime, timezone

from comum import config as cfg

log = logging.getLogger(__name__)


def agora_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _caminho_servico() -> str:
    return f"projects/{cfg.PROJETO}/locations/{cfg.REGIAO}/services/{cfg.SERVICO_API}"


def _caminho_job(nome: str) -> str:
    return f"projects/{cfg.PROJETO}/locations/{cfg.REGIAO}/jobs/{nome}"


# ---------- Cloud Run: API (service) ----------

def estado_api() -> dict:
    """Situação do serviço da API no Cloud Run: URL, se está pronto e a revisão no ar."""
    from google.cloud import run_v2

    servico = run_v2.ServicesClient().get_service(name=_caminho_servico())
    condicao = servico.terminal_condition
    return {
        "url": servico.uri,
        "pronto": condicao.state == run_v2.Condition.State.CONDITION_SUCCEEDED,
        "revisao": servico.latest_ready_revision.split("/")[-1],
        "mensagem": condicao.message,
    }


def chamar_health(url: str, timeout: float = 30.0) -> dict:
    """GET /health na API privada, com token de identidade da conta do Airflow."""
    import google.auth.transport.requests
    import google.oauth2.id_token
    import requests

    token = google.oauth2.id_token.fetch_id_token(google.auth.transport.requests.Request(), url)
    inicio = time.monotonic()
    resposta = requests.get(f"{url}/health", headers={"Authorization": f"Bearer {token}"}, timeout=timeout)
    latencia = round((time.monotonic() - inicio) * 1000)
    try:
        corpo = resposta.json()
    except ValueError:
        corpo = {}
    ok = resposta.status_code == 200 and corpo.get("status") == "ok"
    return {"ok": ok, "http": resposta.status_code, "latencia_ms": latencia}


# ---------- Cloud Run: jobs (simulador e lançador do Dataflow) ----------

def resumo_execucao(execucao) -> dict:
    return {
        "execucao": execucao.name.split("/")[-1],
        "concluidas": execucao.succeeded_count,
        "falhas": execucao.failed_count,
        "rodando": execucao.running_count,
        "inicio": execucao.start_time.isoformat() if execucao.start_time else None,
        "fim": execucao.completion_time.isoformat() if execucao.completion_time else None,
    }


def executar_job(nome: str, env: dict | None = None, timeout_s: int = 3600) -> dict:
    """Executa um Cloud Run Job (com variáveis de ambiente sobrescritas) e espera terminar.

    Levanta exceção se a execução falhar; devolve o resumo da execução se der certo.
    """
    from google.cloud import run_v2

    Overrides = run_v2.RunJobRequest.Overrides
    overrides = None
    if env:
        overrides = Overrides(container_overrides=[Overrides.ContainerOverride(
            env=[run_v2.EnvVar(name=chave, value=str(valor)) for chave, valor in env.items()])])
    operacao = run_v2.JobsClient().run_job(
        request=run_v2.RunJobRequest(name=_caminho_job(nome), overrides=overrides))
    log.info("job %s disparado (%s)", nome, env or "sem parâmetros")
    execucao = operacao.result(timeout=timeout_s)      # a operação termina junto com a execução
    resumo = resumo_execucao(execucao)
    if resumo["falhas"]:
        raise RuntimeError(f"job {nome} terminou com falha: {resumo}")
    return resumo


def ultima_execucao(nome: str) -> dict | None:
    """A execução mais recente de um Cloud Run Job, ou None se ele nunca rodou."""
    from google.cloud import run_v2

    execucoes = list(run_v2.ExecutionsClient().list_executions(parent=_caminho_job(nome)))
    if not execucoes:
        return None
    return resumo_execucao(max(execucoes, key=lambda e: e.create_time))


# ---------- Dataflow ----------

def job_dataflow_ativo(nome: str = cfg.JOB_DATAFLOW) -> dict | None:
    """O job de streaming ativo com esse nome (rodando, iniciando, cancelando...), ou None."""
    from google.cloud import dataflow_v1beta3

    pedido = dataflow_v1beta3.ListJobsRequest(
        project_id=cfg.PROJETO, location=cfg.REGIAO, filter=dataflow_v1beta3.ListJobsRequest.Filter.ACTIVE)
    for job in dataflow_v1beta3.JobsV1Beta3Client().list_jobs(request=pedido):
        if job.name == nome:
            return {"id": job.id, "estado": job.current_state.name,
                    "rodando": job.current_state == dataflow_v1beta3.JobState.JOB_STATE_RUNNING}
    return None


def cancelar_dataflow(job_id: str) -> None:
    from google.cloud import dataflow_v1beta3

    dataflow_v1beta3.JobsV1Beta3Client().update_job(request=dataflow_v1beta3.UpdateJobRequest(
        project_id=cfg.PROJETO, location=cfg.REGIAO, job_id=job_id,
        job=dataflow_v1beta3.Job(requested_state=dataflow_v1beta3.JobState.JOB_STATE_CANCELLED)))


# ---------- Vertex AI ----------

def _endpoint():
    from google.cloud import aiplatform

    aiplatform.init(project=cfg.PROJETO, location=cfg.REGIAO)
    encontrados = aiplatform.Endpoint.list(filter=f'display_name="{cfg.ENDPOINT}"')
    if not encontrados:
        raise RuntimeError(f"endpoint {cfg.ENDPOINT} não existe (bash vertex/registrar_e_publicar.sh)")
    return encontrados[0]


def modelos_no_endpoint() -> list[str]:
    """Ids dos modelos implantados no endpoint. Lista vazia = endpoint desligado (sem custo)."""
    return [modelo.id for modelo in _endpoint().list_models()]


def publicar_modelo() -> str:
    """Implanta o modelo campeão no endpoint (10 a 20 min). Não faz nada se já houver modelo."""
    from google.cloud import aiplatform

    endpoint = _endpoint()
    if endpoint.list_models():
        return "já publicado"
    modelos = aiplatform.Model.list(filter=f'display_name="{cfg.MODELO}"')
    if not modelos:
        raise RuntimeError(f"modelo {cfg.MODELO} não está no Model Registry")
    endpoint.deploy(model=modelos[0], deployed_model_display_name="rf-vol-4h-v1",
                    machine_type=cfg.MAQUINA_ENDPOINT, min_replica_count=1, max_replica_count=1,
                    traffic_percentage=100, sync=True)
    return f"publicado {modelos[0].resource_name}"


def despublicar_modelos() -> int:
    """Tira todos os modelos do endpoint (o endpoint continua existindo, com o mesmo id)."""
    endpoint = _endpoint()
    quantos = len(endpoint.list_models())
    if quantos:
        endpoint.undeploy_all(sync=True)
    return quantos


# ---------- Pub/Sub ----------

def rebobinar_assinatura(assinatura: str = cfg.ASSINATURA_DATAFLOW) -> None:
    """Seek para agora: descarta mensagens antigas que ficaram na assinatura do Dataflow."""
    from google.cloud import pubsub_v1
    from google.protobuf import timestamp_pb2

    agora = timestamp_pb2.Timestamp()
    agora.GetCurrentTime()
    cliente = pubsub_v1.SubscriberClient()
    caminho = cliente.subscription_path(cfg.PROJETO, assinatura)
    cliente.seek(request={"subscription": caminho, "time": agora})


# ---------- Cloud Storage ----------

def gravar_no_gcs(caminho: str, texto: str) -> str:
    """Grava um arquivo de texto no bucket da orquestração e devolve o endereço gs://."""
    from google.cloud import storage

    storage.Client(project=cfg.PROJETO).bucket(cfg.BUCKET).blob(caminho).upload_from_string(
        texto, content_type="application/x-ndjson")
    return f"gs://{cfg.BUCKET}/{caminho}"


# ---------- BigQuery ----------

def carregar_json(uris: list[str], tabela: str, esquema: list[tuple[str, str]]) -> int:
    """Load job: arquivos JSON (um registro por linha) do GCS para a tabela, substituindo o conteúdo.

    Esquema explícito e todas as colunas obrigatórias: um campo faltando derruba a carga inteira.
    Devolve o número de linhas carregadas.
    """
    from google.cloud import bigquery

    config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        schema=[bigquery.SchemaField(nome, tipo, mode="REQUIRED") for nome, tipo in esquema],
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    cliente = bigquery.Client(project=cfg.PROJETO, location=cfg.LOCAL_BQ)
    carga = cliente.load_table_from_uri(uris, tabela, job_config=config)
    carga.result()
    return carga.output_rows


def consultar(sql: str, parametros: dict | None = None) -> list[dict]:
    """Roda uma consulta com parâmetros nomeados (@nome) e devolve as linhas como dicts."""
    from google.cloud import bigquery

    tipos = {int: "INT64", float: "FLOAT64", str: "STRING", bool: "BOOL"}
    params = []
    for nome, valor in (parametros or {}).items():
        if isinstance(valor, datetime):
            params.append(bigquery.ScalarQueryParameter(nome, "TIMESTAMP", valor))
        else:
            params.append(bigquery.ScalarQueryParameter(nome, tipos[type(valor)], valor))
    cliente = bigquery.Client(project=cfg.PROJETO, location=cfg.LOCAL_BQ)
    trabalho = cliente.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=params))
    return [dict(linha) for linha in trabalho.result()]


def registrar_saude(linhas: list[dict]) -> None:
    """Grava as verificações na tabela ops_saude (inserção por streaming)."""
    from google.cloud import bigquery

    erros = bigquery.Client(project=cfg.PROJETO).insert_rows_json(cfg.TABELA_SAUDE, linhas)
    if erros:
        raise RuntimeError(f"falha ao gravar em {cfg.TABELA_SAUDE}: {erros}")


def alertar(mensagem: str, detalhes: dict) -> None:
    """Alerta no Cloud Logging (severidade ERROR, log btc-alertas): base para um alerta por e-mail
    no Cloud Monitoring. Se o Logging falhar, o alerta continua no log da tarefa."""
    log.error("ALERTA: %s %s", mensagem, detalhes)
    try:
        from google.cloud import logging as cloud_logging

        cloud_logging.Client(project=cfg.PROJETO).logger("btc-alertas").log_struct(
            {"mensagem": mensagem, **detalhes}, severity="ERROR")
    except Exception as exc:  # o alerta não pode derrubar a verificação
        log.warning("não foi possível escrever no Cloud Logging: %s", exc)
