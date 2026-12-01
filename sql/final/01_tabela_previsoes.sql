-- Trabalho Final. Destino do ramo de previsão do Dataflow: cada vela de 1 hora vira um evento
-- enriquecido (vela + 13 features calculadas no stream + resposta da API no Cloud Run).
-- Sem partição, pelo mesmo motivo das outras tabelas do stream: poucos milhares de linhas.
CREATE TABLE IF NOT EXISTS `btc.btc_stream_previsoes` (
  hour TIMESTAMP,
  open FLOAT64, high FLOAT64, low FLOAT64, close FLOAT64,
  trade_count INT64, volume_usdt FLOAT64,
  n_minutos INT64,                 -- 60 = hora completa
  return_1h FLOAT64, return_4h FLOAT64, return_8h FLOAT64, volatility_24h FLOAT64,
  volume_ratio_24h FLOAT64, order_flow_ratio FLOAT64, candle_range FLOAT64, candle_body FLOAT64,
  hour_of_day INT64, day_of_week INT64, hour_sin FLOAT64, hour_cos FLOAT64,
  status STRING,                   -- ok | erro_api | sem_historico | hora_incompleta | features_invalidas
  previsao INT64,                  -- 1 = variação de 0,5% ou mais nas próximas 4 h (só com status = 'ok')
  significado STRING,
  erro STRING,                     -- motivo quando status != 'ok'
  tentativas INT64,                -- chamadas feitas à API para este evento
  latencia_ms INT64,               -- da primeira chamada até a resposta, com as novas tentativas
  processado_em TIMESTAMP
);
