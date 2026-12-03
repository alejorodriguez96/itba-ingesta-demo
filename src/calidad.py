"""Controles de calidad con pandas sobre las tablas raw.

Cada control mide un valor y lo compara con dos umbrales:
  - warn:  si se pasa, avisa y el pipeline sigue.
  - error: si se pasa, el script termina con exit code 1 (Airflow marcaría la tarea como fallida).

Los resultados de cada corrida se guardan en raw.calidad_resultados, con ejemplos de ids que fallaron.

Uso:
  python src/calidad.py                              # controla incremental y cdc
  python src/calidad.py --tabla raw.pedidos_cdc      # una sola tabla
  python src/calidad.py --solo-avisar                # nunca termina con error (para explorar)
"""

import argparse
import json
import logging
import sys
import uuid
from dataclasses import dataclass
from typing import Callable

import pandas as pd

from comun import fuente, warehouse

log = logging.getLogger("calidad")

ESTADOS = {"nuevo", "pagado", "enviado", "entregado", "cancelado"}
TABLAS = ["raw.pedidos_incremental", "raw.pedidos_cdc"]


# ----------------------------------------------------------------------------- los controles
@dataclass
class Control:
    nombre: str
    dimension: str
    medir: Callable[[pd.DataFrame, dict], tuple[float, list]]  # -> (valor, ids de ejemplo)
    warn: float
    error: float
    modo: str = "max"  # "max": el valor no debe superar el umbral; "min": no debe quedar por debajo

    def evaluar(self, valor: float) -> str:
        if self.modo == "max":
            return "error" if valor > self.error else "warn" if valor > self.warn else "ok"
        return "error" if valor < self.error else "warn" if valor < self.warn else "ok"


def ejemplos(df: pd.DataFrame, mascara: pd.Series) -> list:
    return df.loc[mascara, "id"].head(5).tolist()


def volumen(df, ctx):
    return len(df), []


def frescura_min(df, ctx):
    if df.empty:
        return float("inf"), []
    ultimo = df["_ingestado_en"].max()
    return round((pd.Timestamp.now(tz="UTC") - ultimo).total_seconds() / 60, 1), []


def ids_duplicados(df, ctx):
    m = df["id"].duplicated(keep=False)
    return int(df.loc[m, "id"].nunique()), ejemplos(df, m)


def pct_cliente_vacio(df, ctx):
    m = df["cliente"].isna() | (df["cliente"].str.strip() == "")
    return round(100 * m.mean(), 2) if len(df) else 0.0, ejemplos(df, m)


def monto_no_positivo(df, ctx):
    m = df["monto"].isna() | (df["monto"] <= 0)
    return int(m.sum()), ejemplos(df, m)


def estado_invalido(df, ctx):
    m = ~df["estado"].isin(ESTADOS)
    return int(m.sum()), ejemplos(df, m)


def pct_diferencia_con_fuente(df, ctx):
    n_fuente = ctx["filas_fuente"]
    return round(100 * abs(len(df) - n_fuente) / max(n_fuente, 1), 2), []


def cuarentena_24h(df, ctx):
    return ctx["cuarentena_24h"], []


CONTROLES = [
    Control("volumen", "Completitud", volumen, warn=150, error=1, modo="min"),
    Control("frescura_minutos", "Frescura", frescura_min, warn=60, error=24 * 60),
    Control("id_unico", "Unicidad", ids_duplicados, warn=0, error=0),
    Control("pct_cliente_vacio", "Completitud", pct_cliente_vacio, warn=0, error=5),
    Control("monto_positivo", "Validez", monto_no_positivo, warn=0, error=10),
    Control("estado_valido", "Validez", estado_invalido, warn=0, error=10),
    Control("pct_dif_con_fuente", "Exactitud", pct_diferencia_con_fuente, warn=0, error=5),
    Control("cuarentena_24h", "Validez", cuarentena_24h, warn=0, error=50),
]


# ----------------------------------------------------------------------------- lectura y guardado
def leer(con, sql: str) -> pd.DataFrame:
    with con.cursor() as cur:
        cur.execute(sql)
        cols = [c.name for c in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def preparar_tabla_resultados(con):
    con.execute("""
        CREATE TABLE IF NOT EXISTS raw.calidad_resultados (
            corrida uuid, tabla text, control text, dimension text,
            valor numeric, umbral_warn numeric, umbral_error numeric, resultado text,
            ejemplos jsonb, ejecutado_en timestamptz DEFAULT now()
        )""")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--tabla", choices=TABLAS, help="controlar una sola tabla")
    p.add_argument("--solo-avisar", action="store_true", help="no terminar con error aunque falle algo")
    args = p.parse_args()

    corrida = uuid.uuid4()
    tablas = [args.tabla] if args.tabla else TABLAS
    with fuente() as src:
        filas_fuente = src.execute("SELECT count(*) FROM tienda.pedidos").fetchone()[0]

    hubo_error = False
    with warehouse() as dst:
        preparar_tabla_resultados(dst)
        cuarentena = dst.execute(
            "SELECT count(*) FROM raw.cuarentena WHERE _ingestado_en > now() - interval '24 hours'"
        ).fetchone()[0]
        ctx = {"filas_fuente": filas_fuente, "cuarentena_24h": cuarentena}

        for tabla in tablas:
            df = leer(dst, f"SELECT id, cliente, monto, estado, _ingestado_en FROM {tabla}")
            df["monto"] = pd.to_numeric(df["monto"])
            df["_ingestado_en"] = pd.to_datetime(df["_ingestado_en"], utc=True)

            print(f"\n{tabla}  ({len(df)} filas; la fuente tiene {filas_fuente})")
            print(f"  {'control':<20} {'dimensión':<12} {'valor':>8} {'warn':>6} {'error':>6}  resultado")
            for c in CONTROLES:
                valor, ids = c.medir(df, ctx)
                resultado = c.evaluar(valor)
                hubo_error |= resultado == "error"
                marca = {"ok": "ok", "warn": "WARN", "error": "ERROR"}[resultado]
                extra = f"  ej. ids {ids}" if ids and resultado != "ok" else ""
                print(f"  {c.nombre:<20} {c.dimension:<12} {valor:>8} {c.warn:>6} {c.error:>6}  {marca}{extra}")
                dst.execute(
                    "INSERT INTO raw.calidad_resultados (corrida, tabla, control, dimension, valor, "
                    "umbral_warn, umbral_error, resultado, ejemplos) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    (corrida, tabla, c.nombre, c.dimension, valor if valor != float("inf") else None,
                     c.warn, c.error, resultado, json.dumps(ids)),
                )

    print(f"\nResultados guardados en raw.calidad_resultados (corrida {corrida}).")
    if hubo_error and not args.solo_avisar:
        log.error("Hay controles en ERROR: el pipeline se frena (exit code 1).")
        sys.exit(1)
    log.info("Sin errores bloqueantes." if not hubo_error else "Hay errores, pero se pidió --solo-avisar.")


if __name__ == "__main__":
    main()
