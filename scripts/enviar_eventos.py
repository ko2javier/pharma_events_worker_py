# scripts/enviar_eventos.py — hace de pharma mientras pharma no publique
#
# El orden de la decisión del 12/10: primero el worker, con eventos de prueba
# que respeten el contrato; que pharma publique de verdad va al final.
#
# Uso (con el docker-compose levantado):
#   python -m scripts.enviar_eventos carrito      un ticket de 2 líneas + su stock.changed
#   python -m scripts.enviar_eventos cancelar 1   cancela la venta 1 (+ stock.changed de reposición)
#   python -m scripts.enviar_eventos duplicado    el MISMO evento dos veces (mismo event_id)
#   python -m scripts.enviar_eventos malo         "cantidad": "tres" → tiene que acabar en la DLQ
#   python -m scripts.enviar_eventos basura       bytes que no son JSON → DLQ también

import asyncio
import json
import random
import sys
import uuid
from datetime import datetime, timezone

from aiokafka import AIOKafkaProducer

from app.config import get_settings

settings = get_settings()

ARTICULOS = [
    ("8470001234567", "Paracetamol 1g 40 comprimidos", 3.50),
    ("8470009876543", "Ibuprofeno 600mg 40 comprimidos", 4.20),
    ("8470005551234", "Omeprazol 20mg 28 cápsulas", 5.10),
]


def sobre(event_type: str, data: dict, ticket_id: str | None = None) -> dict:
    return {
        "event_id": str(uuid.uuid4()),   # lo genera el PRODUCTOR, nunca el worker
        "event_type": event_type,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "producer": "enviar_eventos.py",
        "username": "jabier",
        "client_ip": "127.0.0.1",
        "ticket_id": ticket_id,
        "data": data,
    }


async def enviar(producer: AIOKafkaProducer, codigo: str, evento: dict | bytes) -> None:
    valor = evento if isinstance(evento, bytes) else json.dumps(evento).encode()
    # key=codigo: la clave de partición del contrato. Todo lo de un artículo
    # cae en la misma partición y llega en orden.
    meta = await producer.send_and_wait(settings.kafka_topic, value=valor, key=codigo.encode())
    tipo = evento.get("event_type", "?") if isinstance(evento, dict) else "(bytes)"
    print(f"enviado {tipo:16} codigo={codigo} -> p{meta.partition}@{meta.offset}")


async def main(orden: str, args: list[str]) -> None:
    producer = AIOKafkaProducer(bootstrap_servers=settings.kafka_bootstrap)
    await producer.start()
    try:
        if orden == "carrito":
            ticket = str(uuid.uuid4())
            for codigo, nombre, precio in random.sample(ARTICULOS, 2):
                cantidad = random.randint(1, 3)
                venta_id = random.randint(1, 1_000_000)
                await enviar(producer, codigo, sobre("sale.registered", {
                    "venta_id": venta_id, "codigo": codigo, "nameproducto": nombre,
                    "cantidad": cantidad, "importe": round(precio * cantidad, 2), "dnicliente": "00000000T",
                }, ticket))
                antes = random.randint(20, 60)
                await enviar(producer, codigo, sobre("stock.changed", {
                    "codigo": codigo, "cantidad_anterior": antes,
                    "cantidad_nueva": antes - cantidad, "motivo": "venta",
                }))

        elif orden == "cancelar":
            venta_id = int(args[0])
            codigo, nombre, precio = ARTICULOS[0]
            await enviar(producer, codigo, sobre("sale.cancelled", {
                "venta_id": venta_id, "codigo": codigo, "nameproducto": nombre,
                "cantidad": 1, "importe": precio, "responsable": "jabier",
            }))

        elif orden == "duplicado":
            codigo, nombre, precio = ARTICULOS[1]
            evento = sobre("stock.changed", {
                "codigo": codigo, "cantidad_anterior": 10, "cantidad_nueva": 15, "motivo": "ajuste",
            })
            await enviar(producer, codigo, evento)
            await enviar(producer, codigo, evento)   # el mismo dict: mismo event_id

        elif orden == "malo":
            codigo, nombre, precio = ARTICULOS[2]
            await enviar(producer, codigo, sobre("sale.registered", {
                "venta_id": random.randint(1, 1_000_000), "codigo": codigo, "nameproducto": nombre,
                "cantidad": "tres", "importe": precio * 3,
            }, str(uuid.uuid4())))

        elif orden == "basura":
            await enviar(producer, ARTICULOS[2][0], b"esto no es json {")

        else:
            sys.exit(f"orden desconocida: {orden}")
    finally:
        await producer.stop()


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__ or "uso: python -m scripts.enviar_eventos <carrito|cancelar N|duplicado|malo|basura>")
    asyncio.run(main(sys.argv[1], sys.argv[2:]))
