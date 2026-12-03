"""Conexiones y utilidades compartidas por todos los scripts."""

import logging
import os

import psycopg

FUENTE_URL = os.getenv("FUENTE_URL", "postgresql://app:app@localhost:5434/tienda")
WAREHOUSE_URL = os.getenv("WAREHOUSE_URL", "postgresql://etl:etl@localhost:5435/lake")

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)

COLUMNAS = ["id", "cliente", "producto", "monto", "estado", "creado_en", "actualizado_en"]


def fuente() -> psycopg.Connection:
    return psycopg.connect(FUENTE_URL)


def warehouse() -> psycopg.Connection:
    return psycopg.connect(WAREHOUSE_URL)
