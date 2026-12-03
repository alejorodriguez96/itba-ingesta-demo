"""Ingesta INCREMENTAL por watermark (actualizado_en), con validación y cuarentena.

1. Lee el último watermark guardado en raw.ingesta_estado.
2. Trae de la fuente solo lo modificado desde (watermark - lookback).
   El lookback cubre transacciones que commitearon tarde con un timestamp viejo.
3. Valida cada fila: las válidas se cargan con UPSERT (idempotente),
   las inválidas van a raw.cuarentena con el motivo.
4. Guarda el nuevo watermark en la MISMA transacción que los datos.

Limitación (a propósito): los DELETE de la fuente no se ven nunca.
"""

import argparse
import json
import logging
import time
from datetime import timedelta

from comun import COLUMNAS, fuente, warehouse
from validacion import validar

log = logging.getLogger("incremental")
TABLA = "tienda.pedidos"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--lookback-min", type=int, default=5, help="minutos de solapamiento")
    p.add_argument("--reset", action="store_true", help="borra el watermark: la próxima corrida trae todo")
    a = p.parse_args()

    inicio = time.perf_counter()
    with warehouse() as dst, fuente() as src:
        cur_dst = dst.cursor()
        if a.reset:
            cur_dst.execute("DELETE FROM raw.ingesta_estado WHERE tabla = %s", (TABLA,))
            dst.commit()
            log.info("Watermark borrado")
            return

        cur_dst.execute("SELECT watermark FROM raw.ingesta_estado WHERE tabla = %s", (TABLA,))
        fila = cur_dst.fetchone()
        watermark = fila[0] if fila else None
        desde = watermark - timedelta(minutes=a.lookback_min) if watermark else None
        log.info("Watermark actual: %s -> leo desde %s", watermark, desde or "el principio")

        cur_src = src.cursor()
        cur_src.execute(
            f"SELECT {', '.join(COLUMNAS)} FROM {TABLA} "
            "WHERE %s::timestamptz IS NULL OR actualizado_en > %s ORDER BY actualizado_en",
            (desde, desde),
        )
        filas = [dict(zip(COLUMNAS, f)) for f in cur_src.fetchall()]

        validas, cuarentena = [], []
        nuevo_watermark = watermark
        for r in filas:
            pedido, motivo = validar(r)
            if pedido:
                validas.append([r[c] for c in COLUMNAS])
            else:
                cuarentena.append((TABLA, r["id"], r["actualizado_en"], json.dumps(r, default=str), motivo))
                log.warning("Cuarentena pedido %s: %s", r["id"], motivo)
            if nuevo_watermark is None or r["actualizado_en"] > nuevo_watermark:
                nuevo_watermark = r["actualizado_en"]

        with dst.transaction():
            # Upsert en bloque: COPY a una tabla temporal y un solo INSERT ... ON CONFLICT
            cur_dst.execute("CREATE TEMP TABLE lote (LIKE raw.pedidos_incremental) ON COMMIT DROP")
            with cur_dst.copy(f"COPY lote ({', '.join(COLUMNAS)}) FROM STDIN") as cp:
                for v in validas:
                    cp.write_row(v)
            cur_dst.execute(
                f"""
                INSERT INTO raw.pedidos_incremental ({', '.join(COLUMNAS)})
                SELECT {', '.join(COLUMNAS)} FROM lote
                ON CONFLICT (id) DO UPDATE SET
                    {', '.join(f'{c} = EXCLUDED.{c}' for c in COLUMNAS if c != 'id')},
                    _ingestado_en = now()
                """
            )
            cur_dst.executemany(
                """
                INSERT INTO raw.cuarentena (fuente, registro_id, version, registro, motivo)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                """,
                cuarentena,
            )

            cur_dst.execute(
                """
                INSERT INTO raw.ingesta_estado (tabla, watermark) VALUES (%s, %s)
                ON CONFLICT (tabla) DO UPDATE SET watermark = EXCLUDED.watermark, actualizado_en = now()
                """,
                (TABLA, nuevo_watermark),
            )

    log.info(
        "Carga incremental: %s leídas, %s cargadas, %s a cuarentena en %.2f s. Nuevo watermark: %s",
        len(filas), len(validas), len(cuarentena), time.perf_counter() - inicio, nuevo_watermark,
    )


if __name__ == "__main__":
    main()
