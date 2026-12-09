# app/proyecciones.py — qué hace el worker con cada tipo de evento
#
# Una "proyección" es lo que el worker calcula a partir de los eventos: aquí,
# las líneas de venta y el stock de cada artículo. Es el @Service del worker.
#
# Todas las funciones reciben la sesión YA ABIERTA dentro de la transacción
# del worker (app/worker.py). Ninguna hace commit: si algo falla aquí, se
# deshace también el INSERT en eventos_procesados (idea 3 de la fase 0).
#
# SQL escrito a mano con text(), a propósito: lo que importa en este proyecto
# son las cláusulas (ON CONFLICT, el WHERE de la cancelación) y así se ven tal
# cual. Los :nombre son parámetros enlazados, nunca texto pegado.

import logging

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.eventos import Sobre, StockCambiado, VentaCancelada, VentaRegistrada

log = logging.getLogger(__name__)


class EventoImposible(Exception):
    """Un evento bien formado que no encaja con lo que ya hay (p. ej. cancelar una
    venta que el worker nunca vio). Reintentarlo no lo arregla → DLQ."""


async def venta_registrada(session: AsyncSession, sobre: Sobre) -> None:
    d = VentaRegistrada.model_validate(sobre.data)
    if sobre.ticket_id is None:
        raise EventoImposible("sale.registered sin ticket_id")
    # INSERT a secas, sin ON CONFLICT: si ya existe ese venta_id con OTRO
    # event_id, pharma ha mandado la misma venta dos veces. Eso no se esconde:
    # salta IntegrityError y el evento acaba en la DLQ para que alguien lo mire.
    await session.execute(
        text("""
            INSERT INTO ventas_lineas
                (venta_id, ticket_id, codigo, nameproducto, cantidad, importe, vendedor, vendida_en)
            VALUES
                (:venta_id, :ticket_id, :codigo, :nameproducto, :cantidad, :importe, :vendedor, :vendida_en)
        """),
        {
            "venta_id": d.venta_id,
            "ticket_id": sobre.ticket_id,
            "codigo": d.codigo,
            "nameproducto": d.nameproducto,
            "cantidad": d.cantidad,
            "importe": d.importe,
            "vendedor": sobre.username,
            "vendida_en": sobre.occurred_at,
        },
    )


async def venta_cancelada(session: AsyncSession, sobre: Sobre) -> None:
    d = VentaCancelada.model_validate(sobre.data)
    resultado = await session.execute(
        text("""
            UPDATE ventas_lineas
               SET cancelada_en = :cancelada_en
             WHERE venta_id = :venta_id
               AND cancelada_en IS NULL
        """),
        {"venta_id": d.venta_id, "cancelada_en": sobre.occurred_at},
    )
    # rowcount 0: esa venta no está, o ya estaba cancelada. Como la clave de
    # partición es el codigo, la venta y su cancelación llegan en orden: si no
    # está, es que se vendió antes de que existiera el worker.
    if resultado.rowcount == 0:
        raise EventoImposible(f"cancelación de la venta {d.venta_id}, que no existe o ya estaba cancelada")


async def stock_cambiado(session: AsyncSession, sobre: Sobre) -> None:
    d = StockCambiado.model_validate(sobre.data)
    # Upsert: la primera vez inserta, las siguientes sobrescriben. cantidad_nueva
    # es ABSOLUTA (contrato): no se suma nada, se pone el número que dice pharma.
    await session.execute(
        text("""
            INSERT INTO stock_actual (codigo, cantidad, ultimo_motivo, actualizado_en)
            VALUES (:codigo, :cantidad, :motivo, :actualizado_en)
            ON CONFLICT (codigo) DO UPDATE
               SET cantidad       = EXCLUDED.cantidad,
                   ultimo_motivo  = EXCLUDED.ultimo_motivo,
                   actualizado_en = EXCLUDED.actualizado_en
        """),
        {
            "codigo": d.codigo,
            "cantidad": d.cantidad_nueva,
            "motivo": d.motivo,
            "actualizado_en": sobre.occurred_at,
        },
    )


async def sin_proyeccion(session: AsyncSession, sobre: Sobre) -> None:
    # Los article.* son válidos según el contrato, pero el worker todavía no
    # calcula nada con ellos. Se marcan como procesados (no son un error) y se
    # deja constancia en el log para que no parezca que se pierden.
    log.info("%s %s: sin proyección todavía", sobre.event_type, sobre.event_id)


# El "switch" por tipo. Un tipo fuera de esta tabla no puede llegar: Sobre ya
# lo rechaza al validar event_type.
PROYECCIONES = {
    "sale.registered": venta_registrada,
    "sale.cancelled": venta_cancelada,
    "stock.changed": stock_cambiado,
    "article.created": sin_proyeccion,
    "article.updated": sin_proyeccion,
    "article.retired": sin_proyeccion,
    "article.aemps_linked": sin_proyeccion,
}
