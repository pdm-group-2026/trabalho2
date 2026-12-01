-- Trabalho Final. Gold das previsões em tempo real: uma linha por hora prevista, com o que de
-- fato aconteceu (alvo high_volatility_4h: |retorno log em 4 h| >= 0,5%).
-- O resultado real vem da btc_trades_gold, a Gold do Trabalho 1. Para os dias depois dela
-- (trazidos pela DAG btc_ingestao_binance), é calculado com a mesma regra a partir das velas de
-- 1 minuto; a coluna fonte_real diz de onde veio.
-- A mesma hora reproduzida mais de uma vez fica com a previsão mais recente.
-- Reconstruída pelo Airflow (DAGs btc_demo_ponta_a_ponta e btc_reprocessamento_batch).
CREATE OR REPLACE TABLE `btc.btc_gold_previsoes`
PARTITION BY DATE(hour)
AS
WITH ultima AS (
  SELECT *
  FROM `btc.btc_stream_previsoes`
  WHERE status = 'ok'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY hour ORDER BY processado_em DESC) = 1
),
fechamento AS (   -- fechamento de cada hora = fechamento da última vela de 1 minuto da hora
  SELECT TIMESTAMP_TRUNC(minute, HOUR) AS hour,
         ARRAY_AGG(close ORDER BY minute DESC LIMIT 1)[OFFSET(0)] AS close
  FROM `btc.btc_klines_1m`
  WHERE minute >= (SELECT MIN(hour) FROM ultima)
  GROUP BY hour
),
real_pelas_velas AS (
  SELECT agora.hour,
         IF(ABS(LN(depois.close / agora.close)) >= 0.005, 1, 0) AS high_volatility_4h
  FROM fechamento AS agora
  JOIN fechamento AS depois ON depois.hour = TIMESTAMP_ADD(agora.hour, INTERVAL 4 HOUR)
),
com_real AS (
  SELECT
    p.*,
    COALESCE(g.high_volatility_4h, v.high_volatility_4h) AS real,  -- NULL: as 4 horas seguintes ainda não estão na base
    CASE WHEN g.high_volatility_4h IS NOT NULL THEN 'trades_gold'
         WHEN v.high_volatility_4h IS NOT NULL THEN 'velas_1m'
    END AS fonte_real
  FROM ultima AS p
  LEFT JOIN `btc.btc_trades_gold` AS g USING (hour)
  LEFT JOIN real_pelas_velas AS v USING (hour)
)
SELECT
  hour,
  close,
  n_minutos,
  volatility_24h,
  return_1h,
  volume_ratio_24h,
  order_flow_ratio,
  previsao,
  significado,
  real,
  fonte_real,
  CASE WHEN real IS NULL THEN NULL
       WHEN previsao = real THEN 1
       ELSE 0 END AS acertou,
  latencia_ms,
  tentativas,
  processado_em
FROM com_real;
