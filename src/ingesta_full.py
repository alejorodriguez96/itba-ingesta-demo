"""Ingesta FULL: copia la tabla entera en cada corrida.

Simple y siempre consistente (los borrados desaparecen solos), pero el costo
crece con el tamaño de la tabla, no con lo que cambió.
"""

import logging
import time

from comun import COLUMNAS, fuente, warehouse

log = logging.getLogger("full")


def main():
    inicio = time.perf_counter()
    cols = ", ".join(COLUMNAS)
    with fuente() as src, warehouse() as dst:
        with dst.cursor() as cur_dst, dst.transaction():
            cur_dst.execute("TRUNCATE raw.pedidos_full")
            # COPY de punta a punta: lo más rápido para mover muchas filas
            with src.cursor().copy(f"COPY (SELECT {cols} FROM tienda.pedidos) TO STDOUT") as salida, \
                 cur_dst.copy(f"COPY raw.pedidos_full ({cols}) FROM STDIN") as entrada:
                for bloque in salida:
                    entrada.write(bloque)
            cur_dst.execute("SELECT count(*) FROM raw.pedidos_full")
            filas = cur_dst.fetchone()[0]
    log.info("Carga full: %s filas copiadas en %.2f s", filas, time.perf_counter() - inicio)


if __name__ == "__main__":
    main()
