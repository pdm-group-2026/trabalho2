# Imagem do Airflow: a oficial (que já traz o provider Google com os clientes de BigQuery,
# Cloud Run, Dataflow, Vertex AI e Pub/Sub) + o que a DAG de ingestão da Binance usa.
ARG AIRFLOW_IMAGE_BASE=apache/airflow:3.1.0-python3.12
FROM ${AIRFLOW_IMAGE_BASE}

COPY requirements.txt /requirements.txt
# Fixar apache-airflow na mesma instalação impede que o pip troque a versão do Airflow.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt
