-- Destino de la ingesta: la capa RAW del warehouse / lake.
CREATE SCHEMA raw;

-- 1) Carga completa: se borra y se vuelve a copiar todo
CREATE TABLE raw.pedidos_full (
    id integer, cliente text, producto text, monto numeric(12, 2), estado text,
    creado_en timestamptz, actualizado_en timestamptz,
    _ingestado_en timestamptz DEFAULT now()
);

-- 2) Carga incremental por watermark (actualizado_en)
CREATE TABLE raw.pedidos_incremental (
    id integer PRIMARY KEY, cliente text, producto text, monto numeric(12, 2), estado text,
    creado_en timestamptz, actualizado_en timestamptz,
    _ingestado_en timestamptz DEFAULT now()
);

-- 3) Réplica por CDC (log-based): incluye borrados
CREATE TABLE raw.pedidos_cdc (
    id integer PRIMARY KEY, cliente text, producto text, monto numeric(12, 2), estado text,
    creado_en timestamptz, actualizado_en timestamptz,
    _lsn text, _ingestado_en timestamptz DEFAULT now()
);

-- Historial de eventos CDC tal cual llegan (append-only)
CREATE TABLE raw.cdc_eventos (
    lsn text, xid bigint, operacion text, tabla text, pk integer,
    datos jsonb, _ingestado_en timestamptz DEFAULT now()
);

-- Estado de las ingestas incrementales (el watermark)
CREATE TABLE raw.ingesta_estado (
    tabla text PRIMARY KEY,
    watermark timestamptz,
    actualizado_en timestamptz DEFAULT now()
);

-- Registros que no pasaron la validación
CREATE TABLE raw.cuarentena (
    fuente text, registro_id integer, version timestamptz,
    registro jsonb, motivo text,
    _ingestado_en timestamptz DEFAULT now(),
    PRIMARY KEY (fuente, registro_id, version)
);

-- Resultados de los controles de calidad (src/calidad.py), una fila por control y corrida
CREATE TABLE raw.calidad_resultados (
    corrida uuid, tabla text, control text, dimension text,
    valor numeric, umbral_warn numeric, umbral_error numeric, resultado text,
    ejemplos jsonb, ejecutado_en timestamptz DEFAULT now()
);
