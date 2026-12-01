-- Trabalho Final. Acompanhamento ao vivo na demo: rode durante o replay e veja os eventos chegando.

-- 1) Os últimos eventos que o Dataflow classificou na API
SELECT hour, status, previsao, significado, latencia_ms, tentativas, erro, processado_em
FROM `btc.btc_stream_previsoes`
ORDER BY processado_em DESC
LIMIT 20;

-- 2) Resumo da última hora de processamento
SELECT status, COUNT(*) AS eventos, CAST(ROUND(AVG(latencia_ms)) AS INT64) AS latencia_media_ms,
       MAX(processado_em) AS ultimo_evento
FROM `btc.btc_stream_previsoes`
WHERE processado_em >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
GROUP BY status;
