"""Calidad en la ingesta: el contrato mínimo que tiene que cumplir un pedido.

Cada registro se valida ANTES de cargarlo. Si no cumple, va a raw.cuarentena
con el motivo, en vez de frenar toda la carga o colarse en silencio.
"""

from datetime import datetime
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, Field, ValidationError


class Pedido(BaseModel):
    id: int
    cliente: str = Field(min_length=1)
    producto: str = Field(min_length=1)
    monto: Decimal = Field(gt=0)
    estado: Literal["nuevo", "pagado", "enviado", "entregado", "cancelado"]
    creado_en: datetime
    actualizado_en: datetime


def validar(registro: dict) -> tuple[Pedido | None, str | None]:
    """Devuelve (pedido, None) si es válido, o (None, motivo) si no."""
    try:
        return Pedido(**registro), None
    except ValidationError as e:
        motivo = "; ".join(f"{'.'.join(map(str, err['loc']))}: {err['msg']}" for err in e.errors())
        return None, motivo
