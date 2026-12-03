-- Comparar las tres estrategias contra la fuente (correr en el warehouse)
SELECT 'full'        AS estrategia, count(*) FROM raw.pedidos_full
UNION ALL SELECT 'incremental', count(*) FROM raw.pedidos_incremental
UNION ALL SELECT 'cdc',         count(*) FROM raw.pedidos_cdc;

-- ¿Qué pasó con un pedido? (historial de eventos CDC)
SELECT lsn, operacion, datos->>'estado' AS estado, _ingestado_en
FROM raw.cdc_eventos WHERE pk = 10 ORDER BY _ingestado_en;

-- ¿Qué quedó en cuarentena y por qué?
SELECT registro_id, motivo, registro->>'monto' AS monto, registro->>'estado' AS estado
FROM raw.cuarentena ORDER BY _ingestado_en DESC;

-- Estado de la ingesta incremental
SELECT * FROM raw.ingesta_estado;

-- Historial de controles de calidad: lo que no dio ok, última corrida primero
SELECT ejecutado_en, tabla, control, dimension, valor, umbral_warn, umbral_error, resultado, ejemplos
FROM raw.calidad_resultados
WHERE resultado <> 'ok'
ORDER BY ejecutado_en DESC, tabla, control;
