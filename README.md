# ingesta-demo

Práctica de la clase 11 (Ingesta y calidad de datos) — Diplomatura en Cloud Data Engineering.

Una base operacional (`fuente`, Postgres con `wal_level=logical`) y un destino (`warehouse`).
Tres formas de ingerir la misma tabla, validación en la ingesta y controles de calidad sobre las tablas:

| Script | Qué hace |
| --- | --- |
| `src/ingesta_full.py` | Copia la tabla entera (TRUNCATE + COPY) |
| `src/ingesta_incremental.py` | Watermark por `actualizado_en` + lookback + upsert + validación y cuarentena |
| `src/cdc.py` | CDC por log con un replication slot (`test_decoding`): inserts, updates y deletes, con schema evolution |
| `src/actividad.py` | Simula la app: INSERT/UPDATE/DELETE, datos malos, carga masiva, columna nueva |
| `src/validacion.py` | El contrato del pedido, con Pydantic |
| `src/calidad.py` | Controles de calidad con pandas: severidad, umbrales warn/error, resultados en `raw.calidad_resultados` y exit code 1 si algo frena |

## Levantar

```bash
docker compose up -d                 # fuente (5434) y warehouse (5435)
docker compose build ingesta         # imagen con los scripts
```

Todos los scripts se corren así:

```bash
docker compose run --rm ingesta python src/<script>.py [opciones]
```

## Consultar

```bash
docker compose exec fuente    psql -U app -d tienda
docker compose exec warehouse psql -U etl -d lake
```

`consultas.sql` tiene las consultas para comparar las estrategias, ver eventos CDC, la cuarentena y el historial de controles de calidad.

## Importante: el replication slot

Un slot que nadie lee retiene WAL y puede llenar el disco de la fuente. Al terminar:

```bash
docker compose run --rm ingesta python src/cdc.py borrar
docker compose down -v
```
