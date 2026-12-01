#!/usr/bin/env bash
#
# instalar_airflow.sh — instalação completa com um comando, no Cloud Shell.
#
#   00_setup.sh      APIs, bucket da orquestração, tabelas do Trabalho Final no BigQuery
#   10_airflow_vm.sh conta de serviço, firewall IAP, VM com Airflow (envia as DAGs)
#
# Idempotente: se o Cloud Shell cair, rode de novo e ele continua de onde parou.
#
# Uso (a partir da raiz do repositório):
#   gcloud config set project pdm-trabalho-508212
#   bash orquestracao/gcloud/instalar_airflow.sh

source "$(dirname "$0")/config.sh"
exige_projeto

bash "${GCLOUD_DIR}/00_setup.sh"
bash "${GCLOUD_DIR}/10_airflow_vm.sh"
