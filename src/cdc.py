"""CDC log-based: leer los cambios del WAL de Postgres y replicarlos en el warehouse.

Uso:
    python src/cdc.py iniciar        # crea el replication slot + snapshot inicial
    python src/cdc.py                # procesa los cambios pendientes y termina
    python src/cdc.py --seguir       # queda escuchando (streaming), cada 2 s
    python src/cdc.py estado         # cuánto WAL está reteniendo el slot
    python src/cdc.py borrar         # elimina el slot (¡si no, retiene WAL para siempre!)

Cómo funciona:
- Un *replication slot* con el plugin test_decoding (viene con Postgres) convierte
  el WAL en texto: "table tienda.pedidos: UPDATE: id[integer]:5 estado[text]:'pagado' ...".
- Leemos con peek (sin consumir), aplicamos en el warehouse y recién después
  avanzamos el slot. Si el proceso muere en el medio, los cambios se vuelven a leer:
  entrega *at-least-once*, y como aplicamos con UPSERT/DELETE, es idempotente.
- Schema evolution: si llega una columna que el destino no tiene, se agrega sola
  (solo agregar). Un cambio de tipo no se adapta: el evento va a cuarentena.

En producción esto lo hace Debezium (o un servicio administrado) y publica los
eventos en Kafka; la idea es la misma.
"""

import argparse
import json
import logging
import re
import time

from comun import COLUMNAS, fuente, warehouse

log = logging.getLogger("cdc")
SLOT = "ingesta_pedidos"
TABLA_FUENTE = "tienda.pedidos"
DESTINO = "raw.pedidos_cdc"

CAMBIO = re.compile(r"^table (?P<tabla>[\w.]+): (?P<op>INSERT|UPDATE|DELETE): (?P<resto>.*)$")
CAMPO = re.compile(r"(?P<col>\w+)\[(?P<tipo>[^\]]+)\]:(?P<val>'(?:[^']|'')*'|\S+)")


def parsear(texto: str):
    """'table tienda.pedidos: INSERT: id[integer]:1 cliente[text]:'Ana' ...' -> dict."""
    m = CAMBIO.match(texto)
    if not m:
        return None  # BEGIN / COMMIT
    campos, tipos = {}, {}
    for c in CAMPO.finditer(m["resto"]):
        val = c["val"]
        if val == "null":
            val = None
        elif val.startswith("'"):
            val = val[1:-1].replace("''", "'")
        campos[c["col"]] = val
        tipos[c["col"]] = c["tipo"]
    return {"tabla": m["tabla"], "op": m["op"], "campos": campos, "tipos": tipos}


def columnas_destino(cur) -> dict[str, str]:
    esquema, tabla = DESTINO.split(".")
    cur.execute(
        "SELECT column_name, format_type(a.atttypid, a.atttypmod) "
        "FROM information_schema.columns c "
        "JOIN pg_attribute a ON a.attrelid = %s::regclass AND a.attname = c.column_name "
        "WHERE c.table_schema = %s AND c.table_name = %s",
        (DESTINO, esquema, tabla),
    )
    return dict(cur.fetchall())


def tipo_base(t: str) -> str:
    return t.split("(")[0].strip()


def evolucionar_esquema(cur, cambio, destino: dict[str, str]) -> str | None:
    """Agrega columnas nuevas. Devuelve un motivo si hay un cambio incompatible."""
    for col, tipo in cambio["tipos"].items():
        if col not in destino:
            cur.execute(f'ALTER TABLE {DESTINO} ADD COLUMN "{col}" {tipo}')
            destino[col] = tipo
            log.warning("Schema evolution: nueva columna %s (%s) agregada en %s", col, tipo, DESTINO)
        elif tipo_base(destino[col]) != tipo_base(tipo):
            return f"cambio de tipo en {col}: destino {destino[col]}, fuente {tipo}"
    return None


def aplicar(cur, lsn, xid, cambio, destino):
    pk = int(cambio["campos"]["id"])
    cur.execute(
        "INSERT INTO raw.cdc_eventos (lsn, xid, operacion, tabla, pk, datos) VALUES (%s, %s, %s, %s, %s, %s)",
        (str(lsn), xid, cambio["op"], cambio["tabla"], pk, json.dumps(cambio["campos"])),
    )
    if cambio["op"] == "DELETE":
        cur.execute(f"DELETE FROM {DESTINO} WHERE id = %s", (pk,))
        return
    motivo = evolucionar_esquema(cur, cambio, destino)
    if motivo:
        log.error("Pedido %s a cuarentena: %s", pk, motivo)
        cur.execute(
            "INSERT INTO raw.cuarentena (fuente, registro_id, version, registro, motivo) "
            "VALUES (%s, %s, now(), %s, %s) ON CONFLICT DO NOTHING",
            ("cdc:" + cambio["tabla"], pk, json.dumps(cambio["campos"]), motivo),
        )
        return
    cols = list(cambio["campos"]) + ["_lsn"]
    vals = list(cambio["campos"].values()) + [str(lsn)]
    cur.execute(
        f"""
        INSERT INTO {DESTINO} ({', '.join(f'"{c}"' for c in cols)})
        VALUES ({', '.join(['%s'] * len(vals))})
        ON CONFLICT (id) DO UPDATE SET
            {', '.join(f'"{c}" = EXCLUDED."{c}"' for c in cols if c != 'id')},
            _ingestado_en = now()
        """,
        vals,
    )


def iniciar():
    with fuente() as src, warehouse() as dst:
        s = src.cursor()
        s.execute("SELECT 1 FROM pg_replication_slots WHERE slot_name = %s", (SLOT,))
        if s.fetchone():
            log.info("El slot %s ya existe", SLOT)
            return
        # 1) Primero el slot: desde acá, ningún cambio se pierde
        s.execute("SELECT lsn FROM pg_create_logical_replication_slot(%s, 'test_decoding')", (SLOT,))
        log.info("Slot %s creado en LSN %s", SLOT, s.fetchone()[0])
        # 2) Después el snapshot inicial. Lo que cambie en el medio llega por el slot
        #    y se aplica con UPSERT, así que no importa si se repite.
        s.execute(f"SELECT {', '.join(COLUMNAS)} FROM {TABLA_FUENTE}")
        filas = s.fetchall()
        with dst.transaction():
            d = dst.cursor()
            d.execute(f"TRUNCATE {DESTINO}")
            with d.copy(f"COPY {DESTINO} ({', '.join(COLUMNAS)}) FROM STDIN") as cp:
                for f in filas:
                    cp.write_row(f)
        log.info("Snapshot inicial: %s filas copiadas a %s", len(filas), DESTINO)


def procesar(lote: int = 1000) -> int:
    with fuente() as src, warehouse() as dst:
        s = src.cursor()
        s.execute("SELECT lsn, xid, data FROM pg_logical_slot_peek_changes(%s, NULL, %s)", (SLOT, lote))
        cambios = s.fetchall()
        if not cambios:
            return 0
        aplicados, ultimo_commit = 0, None
        with dst.transaction():
            d = dst.cursor()
            destino = columnas_destino(d)
            for lsn, xid, data in cambios:
                if data.startswith("COMMIT"):
                    ultimo_commit = lsn
                    continue
                cambio = parsear(data)
                if not cambio or cambio["tabla"] != TABLA_FUENTE:
                    continue
                aplicar(d, lsn, xid, cambio, destino)
                aplicados += 1
                log.info("%-6s pedido %s", cambio["op"], cambio["campos"].get("id"))
        # 3) Recién con los datos commiteados en el destino, avanzamos el slot
        if ultimo_commit:
            s.execute("SELECT pg_replication_slot_advance(%s, %s)", (SLOT, ultimo_commit))
        return aplicados


def estado():
    with fuente() as src:
        s = src.cursor()
        s.execute(
            "SELECT slot_name, active, confirmed_flush_lsn, "
            "pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS pendiente, "
            "pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS wal_retenido "
            "FROM pg_replication_slots WHERE slot_name = %s",
            (SLOT,),
        )
        fila = s.fetchone()
        log.info("Slot: %s", dict(zip(["slot", "activo", "confirmado_hasta", "pendiente_de_leer", "wal_retenido"], fila)) if fila else "no existe")


def borrar():
    with fuente() as src:
        src.execute("SELECT pg_drop_replication_slot(%s)", (SLOT,))
    log.info("Slot %s eliminado", SLOT)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("accion", nargs="?", default="procesar", choices=["iniciar", "procesar", "estado", "borrar"])
    p.add_argument("--seguir", action="store_true", help="quedarse escuchando cambios (Ctrl+C para salir)")
    p.add_argument("--cada", type=float, default=2.0, help="segundos entre lecturas con --seguir")
    a = p.parse_args()

    if a.accion == "iniciar":
        return iniciar()
    if a.accion == "estado":
        return estado()
    if a.accion == "borrar":
        return borrar()
    if not a.seguir:
        log.info("Cambios aplicados: %s", procesar())
        return
    log.info("Escuchando cambios de %s (Ctrl+C para salir)...", TABLA_FUENTE)
    try:
        while True:
            procesar()
            time.sleep(a.cada)
    except KeyboardInterrupt:
        log.info("Listo")


if __name__ == "__main__":
    main()
