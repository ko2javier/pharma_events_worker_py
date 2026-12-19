# app/eventos.py — el contrato de eventos, en código
#
# Fuente: coordinador-proyectos/CONTRATO_EVENTOS_PHARMA.md (decidido el 25/10).
# Son los DTO de pharma_back_py (app/schemas/), pero para mensajes de Kafka en
# vez de peticiones HTTP: Pydantic valida igual que un @Valid de Spring.
#
# Esto es lo que separa un fallo PERMANENTE de uno pasajero: si un mensaje no
# pasa por estas clases, por muchas veces que se reintente no va a pasar nunca
# ("cantidad": "tres" sigue siendo "tres" mañana) → va directo a la DLQ.

from decimal import Decimal
from typing import Any, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, Field

TipoEvento = Literal[
    "sale.registered",
    "sale.cancelled",
    "stock.changed",
    "article.created",
    "article.updated",
    "article.retired",
    "article.aemps_linked",
]


class Sobre(BaseModel):
    """La envoltura común a todos los eventos."""

    event_id: UUID                 # lo genera el PRODUCTOR; es la clave de la idempotencia
    event_type: TipoEvento         # un tipo que no está en la lista → error de validación → DLQ
    # AwareDatetime y no datetime: obliga a que venga CON zona ("...Z" o "+01:00").
    # Una fecha sin zona es justo la trampa del activity_log (hora local del
    # contenedor) que el contrato prohíbe repetir.
    occurred_at: AwareDatetime
    producer: str
    username: str
    client_ip: str | None = None
    ticket_id: UUID | None = None  # sólo lo llevan las ventas
    data: dict[str, Any]           # se valida aparte, con la clase de su tipo (abajo)


# ── El "data" de cada tipo ──────────────────────────────────────────────
# Sólo los que el worker proyecta hoy. Los de artículos se dan por procesados
# sin proyección (ver proyecciones.py).

class VentaRegistrada(BaseModel):
    venta_id: int
    codigo: str = Field(max_length=13)
    nameproducto: str
    cantidad: int = Field(gt=0)
    importe: Decimal               # Decimal y no float: es dinero (en pharma es Double, deuda heredada)
    dnicliente: str | None = None  # llega, pero el worker NO lo guarda: un panel de ventas no necesita DNIs


class VentaCancelada(BaseModel):
    venta_id: int
    codigo: str = Field(max_length=13)
    nameproducto: str
    cantidad: int
    importe: Decimal
    responsable: str


class StockCambiado(BaseModel):
    codigo: str = Field(max_length=13)
    cantidad_anterior: int
    cantidad_nueva: int = Field(ge=0)
    motivo: Literal["venta", "cancelacion", "ajuste", "reposicion"]
