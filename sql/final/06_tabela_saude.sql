-- Trabalho Final. Registro das verificações de saúde feitas pelo Airflow (DAG btc_monitoramento):
-- uma linha por componente a cada execução. Serve de histórico e de base para alertas.
CREATE TABLE IF NOT EXISTS `btc.ops_saude` (
  verificado_em TIMESTAMP,
  execucao STRING,        -- run_id da DAG
  componente STRING,      -- api, endpoint_vertex, dataflow, simulador, ambiente, previsoes
  ok BOOL,
  detalhe STRING
)
PARTITION BY DATE(verificado_em);
