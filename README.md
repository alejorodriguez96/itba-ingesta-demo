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
| `soda/contratos/pedidos.yml` | El mismo contrato declarado en YAML con [Soda Core v4](https://docs.soda.io/soda-v4/reference/contract-language-reference): se ejecuta como SQL dentro del warehouse |

## Levantar

```bash
docker compose up -d                 # fuente (5434) y warehouse (5435)
docker compose build ingesta         # imagen con los scripts
```

Todos los scripts se corren así:

```bash
docker compose run --rm ingesta python src/<script>.py [opciones]
```

## Contratos de datos con Soda

`soda/contratos/pedidos.yml` describe qué tiene que cumplir la tabla de pedidos: columnas y tipos (schema), nulos, duplicados, valores válidos, volumen, frescura, una regla entre columnas y una métrica con SQL propio. `soda/warehouse.yml` es la conexión.

```bash
docker compose run --rm ingesta soda contract test   -c soda/contratos/pedidos.yml     # solo sintaxis, sin base
docker compose run --rm ingesta soda contract verify -ds soda/warehouse.yml -c soda/contratos/pedidos.yml
docker compose run --rm ingesta soda contract verify -ds soda/warehouse.yml -c soda/contratos/pedidos.yml --set TABLA=pedidos_cdc
```

Para ver fallar el contrato: correr `src/actividad.py` (mete datos malos en la fuente), ingerir con `src/cdc.py` (que no valida reglas de negocio) y verificar sobre `pedidos_cdc`: saltan `monto`, `estado` y `cliente`. Sobre `pedidos_incremental` esos registros quedaron en cuarentena, así que ahí los checks de columnas pasan y avisa el de cuarentena.

Es el mismo contrato que ya estaba en dos lugares, en tres sabores:

| | `validacion.py` (Pydantic) | `calidad.py` (pandas) | Soda |
| --- | --- | --- | --- |
| Cuándo | Fila por fila, antes de cargar | Sobre la tabla cargada | Sobre la tabla cargada |
| Dónde corre | En Python | Trae la tabla a Python | SQL en el warehouse: los datos no se mueven |
| Si falla | Cuarentena | Exit code 1 | Exit code 1 (fail) o 2 (solo warn) |
| Se escribe en | Código | Código | YAML declarativo |

Lo que no se traslada: `pct_dif_con_fuente` compara dos bases distintas y sigue en `calidad.py`.

Ojo con los exit codes si se orquesta con Airflow: `0` ok, `1` falló algún check, `2` solo avisos, `3` error de ejecución (conexión, YAML). Un `BashOperator` marca como fallida la tarea ante el `2`, así que hay que decidir si un aviso frena o no.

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
