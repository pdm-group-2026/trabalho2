-- Trabalho Final. Ingestão (DAG btc_ingestao_binance): troca os dias baixados da Binance na
-- btc_klines_1m, a fita de velas de 1 minuto que o simulador reproduz no Pub/Sub.
-- Idempotente: um dia carregado de novo substitui o anterior, sem duplicar. A transação garante
-- que o simulador nunca leia um dia pela metade.
BEGIN TRANSACTION;

DELETE FROM `btc.btc_klines_1m`
WHERE DATE(minute) IN (SELECT DISTINCT DATE(minute) FROM `btc.staging_klines_1m`);

INSERT INTO `btc.btc_klines_1m`
  (minute, open, high, low, close, trade_count, volume_btc, volume_usdt, taker_buy_volume_usdt, sum_price_qty)
SELECT minute, open, high, low, close, trade_count, volume_btc, volume_usdt, taker_buy_volume_usdt, sum_price_qty
FROM `btc.staging_klines_1m`;

COMMIT TRANSACTION;
