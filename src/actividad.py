"""Simula la actividad de la app sobre la base operacional.

Uso:
    python src/actividad.py                      # 30 operaciones al azar
    python src/actividad.py --operaciones 200 --pausa 0.5
    python src/actividad.py --carga-masiva 200000  # para comparar full vs incremental
    python src/actividad.py --agregar-columna      # schema evolution: nueva columna "canal"

Cada operación es un INSERT, UPDATE o DELETE. Cada tanto mete un dato malo
(monto negativo, estado inválido, cliente vacío), como pasa en la vida real.
"""

import argparse
import logging
import random
import time

from comun import fuente

log = logging.getLogger("actividad")

CLIENTES = ["Ana", "Bruno", "Carla", "Diego", "Elena", "Facundo", "Gala", "Hugo"]
PRODUCTOS = ["Café", "Medialuna", "Tostado", "Jugo", "Budín", "Ensalada"]
ESTADOS = ["nuevo", "pagado", "enviado", "entregado", "cancelado"]


def columnas_extra(cur) -> list[str]:
    cur.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'tienda' AND table_name = 'pedidos' AND column_name = 'canal'"
    )
    return ["canal"] if cur.fetchone() else []


def insertar(cur, extra):
    malo = random.random() < 0.1
    cliente = random.choice(CLIENTES + ([""] if malo else []))
    monto = round(random.uniform(500, 9000), 2) * (-1 if malo and random.random() < 0.5 else 1)
    estado = "nuevo" if not malo else random.choice(["nuevo", "NUEVO", "???"])
    cols, vals = ["cliente", "producto", "monto", "estado"], [cliente, random.choice(PRODUCTOS), monto, estado]
    if "canal" in extra:
        cols.append("canal")
        vals.append(random.choice(["web", "app", "local"]))
    cur.execute(
        f"INSERT INTO tienda.pedidos ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(vals))}) RETURNING id",
        vals,
    )
    log.info("INSERT  pedido %s%s", cur.fetchone()[0], "  (con un dato malo)" if malo else "")


def actualizar(cur):
    cur.execute("SELECT id, estado FROM tienda.pedidos ORDER BY random() LIMIT 1")
    fila = cur.fetchone()
    if not fila:
        return
    nuevo = random.choice([e for e in ESTADOS if e != fila[1]])
    cur.execute("UPDATE tienda.pedidos SET estado = %s WHERE id = %s", (nuevo, fila[0]))
    log.info("UPDATE  pedido %s: %s -> %s", fila[0], fila[1], nuevo)


def borrar(cur):
    cur.execute("DELETE FROM tienda.pedidos WHERE id = (SELECT id FROM tienda.pedidos ORDER BY random() LIMIT 1) RETURNING id")
    fila = cur.fetchone()
    if fila:
        log.info("DELETE  pedido %s", fila[0])


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--operaciones", type=int, default=30)
    p.add_argument("--pausa", type=float, default=0.2, help="segundos entre operaciones")
    p.add_argument("--carga-masiva", type=int, default=0, help="insertar N pedidos de una")
    p.add_argument("--agregar-columna", action="store_true", help="ALTER TABLE: agrega la columna canal")
    a = p.parse_args()

    with fuente() as con, con.cursor() as cur:
        if a.agregar_columna:
            cur.execute("ALTER TABLE tienda.pedidos ADD COLUMN IF NOT EXISTS canal text DEFAULT 'web'")
            log.info("Schema evolution en la fuente: nueva columna tienda.pedidos.canal")
            return
        if a.carga_masiva:
            cur.execute(
                """
                INSERT INTO tienda.pedidos (cliente, producto, monto, estado)
                SELECT (ARRAY['Ana','Bruno','Carla','Diego'])[1 + i %% 4],
                       (ARRAY['Café','Medialuna','Tostado'])[1 + i %% 3],
                       500 + i %% 9000, 'nuevo'
                FROM generate_series(1, %s) AS i
                """,
                (a.carga_masiva,),
            )
            log.info("Carga masiva: %s pedidos nuevos", a.carga_masiva)
            return

        extra = columnas_extra(cur)
        for _ in range(a.operaciones):
            r = random.random()
            if r < 0.6:
                insertar(cur, extra)
            elif r < 0.9:
                actualizar(cur)
            else:
                borrar(cur)
            con.commit()
            time.sleep(a.pausa)


if __name__ == "__main__":
    main()
