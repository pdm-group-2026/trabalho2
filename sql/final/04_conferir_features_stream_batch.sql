-- Trabalho Final. As 13 features que o Dataflow calcula no estado (sem BigQuery) conferidas em batch,
-- hora a hora, contra duas referências:
--   iguais_a_fita     btc_features_da_fita: mesmas regras da Gold do T1 sobre a fita de 1 minuto,
--                     com o mesmo desempate de trades do stream. Tem que dar true (tolerância 1e-6).
--   dif_vol_gold_t1   diferença relativa da volatilidade para a Gold do T1, a usada no treino. Não é
--                     zero em horas agitadas: a Silver do T1 escolhe o fechamento entre trades do
--                     mesmo milissegundo sem critério fixo (até 0,06% em 26/06/2026).
-- Em 26/06/2026 as previsões do stream e as do batch (POST /prever com fonte batch, que usa a Gold
-- do T1) foram idênticas nas 5 horas da demo: a diferença do desempate não muda a classe prevista.
WITH p AS (
  SELECT * FROM `btc.btc_stream_previsoes`
  WHERE status = 'ok'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY hour ORDER BY processado_em DESC) = 1
)
SELECT
  p.hour,
  p.trade_count = f.trade_count
    AND ABS(p.return_1h - f.return_1h)               <= 1e-6 * ABS(f.return_1h) + 1e-12
    AND ABS(p.return_4h - f.return_4h)               <= 1e-6 * ABS(f.return_4h) + 1e-12
    AND ABS(p.return_8h - f.return_8h)               <= 1e-6 * ABS(f.return_8h) + 1e-12
    AND ABS(p.volatility_24h - f.volatility_24h)     <= 1e-6 * f.volatility_24h
    AND ABS(p.volume_ratio_24h - f.volume_ratio_24h) <= 1e-6 * f.volume_ratio_24h
    AND ABS(p.order_flow_ratio - f.order_flow_ratio) <= 1e-6 * ABS(f.order_flow_ratio) + 1e-12
    AND ABS(p.candle_range - f.candle_range)         <= 1e-6 * f.candle_range
    AND ABS(p.candle_body - f.candle_body)           <= 1e-6 * ABS(f.candle_body) + 1e-12
    AND p.hour_of_day = f.hour_of_day
    AND p.day_of_week = f.day_of_week
    AND ABS(p.hour_sin - f.hour_sin) <= 1e-9
    AND ABS(p.hour_cos - f.hour_cos) <= 1e-9 AS iguais_a_fita,
  ROUND(ABS(p.volatility_24h - g.volatility_24h) / g.volatility_24h, 6) AS dif_vol_gold_t1,
  p.previsao,
  g.high_volatility_4h AS real
FROM p
JOIN `btc.btc_features_da_fita` AS f USING (hour)
LEFT JOIN `btc.btc_trades_gold` AS g USING (hour)
ORDER BY p.hour;
