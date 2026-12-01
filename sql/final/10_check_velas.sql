-- Trabalho Final. Regras de qualidade da ingestão (BigQueryCheckOperator na DAG btc_ingestao_binance):
-- a tarefa falha se alguma coluna for falsa. Olha só os dias que acabaram de ser carregados.
WITH carregados AS (
  SELECT DISTINCT DATE(minute) AS dia FROM `btc.staging_klines_1m`
),
dias AS (
  SELECT DATE(k.minute) AS dia, COUNT(*) AS velas, COUNT(DISTINCT k.minute) AS minutos
  FROM `btc.btc_klines_1m` AS k
  WHERE DATE(k.minute) IN (SELECT dia FROM carregados)
  GROUP BY dia
)
SELECT
  (SELECT COUNT(*) FROM carregados) > 0                                     AS tem_dias_carregados,
  COUNT(*) = (SELECT COUNT(*) FROM carregados)                              AS todos_os_dias_na_fita,
  -- sem buraco: todos os dias entre o primeiro e o último carregados estão na fita
  COUNT(*) = DATE_DIFF(MAX(dia), MIN(dia), DAY) + 1                         AS periodo_sem_dia_faltando,
  COUNTIF(velas != minutos) = 0                                             AS uma_vela_por_minuto,
  -- arquivo truncado: dia com menos da metade dos 1440 minutos
  COUNTIF(minutos < 720) = 0                                                AS nenhum_dia_pela_metade
FROM dias;
