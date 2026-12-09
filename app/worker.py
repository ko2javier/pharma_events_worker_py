# app/worker.py — el consumidor
#
# El equivalente de AuditConsumer.java en ko2-kafka-events, con las cuatro
# ideas de la fase 0 metidas dentro:
#
#   1. Marcapáginas por grupo       -> group_id de config.py
#   2. Primero guardar, luego ack   -> commit() DESPUÉS de procesar(), y a mano
#   3. event_id + transacción       -> procesar(): todo en un session.begin()
#   4. DLQ y reintentos             -> a_la_dlq() y el bucle de main()
#
# Arrancar:  python -m app.worker   (con el docker-compose levantado)

import asyncio
import json
import logging
import os

from aiokafka import AIOKafkaConsumer, ConsumerRecord, TopicPartition
from aiokafka.errors import CommitFailedError
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import DataError, IntegrityError

from app.config import get_settings
from app.database import Session, engine
from app.eventos import Sobre
from app.proyecciones import PROYECCIONES, EventoImposible

log = logging.getLogger("worker")
settings = get_settings()

# ── Qué es un fallo PERMANENTE ──────────────────────────────────────────
# Sólo estos van a la DLQ. Todo lo demás (Postgres caído, red, un bug nuestro)
# se trata como PASAJERO y se reintenta sin saltar el evento: un evento
# atascado se ve (el LAG sube, el log grita); uno mandado a la DLQ por error
# no lo ve nadie. Ante la duda, atascarse.
FALLOS_PERMANENTES = (
    UnicodeDecodeError,     # los bytes ni siquiera son texto
    json.JSONDecodeError,   # texto, pero no JSON
    ValidationError,        # JSON, pero no cumple el contrato ("cantidad": "tres")
    IntegrityError,         # choca con una restricción de la base (venta_id repetido)
    DataError,              # un valor que la columna no admite
    EventoImposible,        # bien formado, pero no encaja (cancelar una venta desconocida)
)


async def procesar(msg: ConsumerRecord) -> None:
    """Procesa UN mensaje. Si lanza una excepción de FALLOS_PERMANENTES, el
    mensaje es malo; si lanza cualquier otra, hay que reintentar."""
    sobre = Sobre.model_validate(json.loads(msg.value.decode("utf-8")))

    # @Transactional: session.begin() hace COMMIT al salir del bloque sin
    # errores y ROLLBACK si sale por una excepción. Los dos INSERT van dentro.
    async with Session() as session, session.begin():
        # La marca de idempotencia, PRIMERO y en la misma transacción.
        # ON CONFLICT DO NOTHING + RETURNING: si el event_id ya estaba, no
        # inserta nada y no devuelve fila. Es Postgres quien decide, en una
        # sola sentencia: no hay hueco entre "mirar" y "guardar".
        nuevo = await session.execute(
            text("""
                INSERT INTO eventos_procesados (event_id, event_type, topic, particion, "offset")
                VALUES (:event_id, :event_type, :topic, :particion, :offset)
                ON CONFLICT (event_id) DO NOTHING
                RETURNING event_id
            """),
            {
                "event_id": sobre.event_id,
                "event_type": sobre.event_type,
                "topic": msg.topic,
                "particion": msg.partition,
                "offset": msg.offset,
            },
        )
        if nuevo.first() is None:
            log.info("DUPLICADO %s (%s) — ya procesado, se ignora", sobre.event_id, sobre.event_type)
            return

        await PROYECCIONES[sobre.event_type](session, sobre)

    log.info("OK %s %s [p%d@%d]", sobre.event_type, sobre.event_id, msg.partition, msg.offset)


async def a_la_dlq(msg: ConsumerRecord, error: Exception) -> None:
    """Guarda el mensaje malo en eventos_fallidos, en una transacción NUEVA: la
    del evento ya se deshizo al saltar la excepción."""
    texto = msg.value.decode("utf-8", errors="replace")
    try:
        event_id = json.loads(texto).get("event_id")
    except (json.JSONDecodeError, AttributeError):
        event_id = None

    async with Session() as session, session.begin():
        await session.execute(
            text("""
                INSERT INTO eventos_fallidos (event_id, topic, particion, "offset", clave, mensaje, error)
                VALUES (CAST(:event_id AS UUID), :topic, :particion, :offset, :clave, :mensaje, :error)
                ON CONFLICT (topic, particion, "offset") DO NOTHING
            """),
            {
                "event_id": event_id,
                "topic": msg.topic,
                "particion": msg.partition,
                "offset": msg.offset,
                "clave": msg.key.decode("utf-8", errors="replace") if msg.key else None,
                "mensaje": texto,
                "error": f"{type(error).__name__}: {error}"[:2000],
            },
        )
    log.warning("DLQ [p%d@%d] %s: %s", msg.partition, msg.offset,
                type(error).__name__, " | ".join(str(error).splitlines()))


async def procesar_con_reintentos(msg: ConsumerRecord) -> None:
    """No vuelve hasta que el mensaje está procesado o en la DLQ."""
    espera = 1.0
    while True:
        try:
            try:
                await procesar(msg)
            except FALLOS_PERMANENTES as e:
                # El event_id de un mensaje malo NO queda en eventos_procesados
                # (la transacción se deshizo), sólo en la DLQ.
                await a_la_dlq(msg, e)
            return
        except Exception as e:
            # PENDIENTE (opción B, 09/12, aplazada por Jabier): aquí van mezclados
            # los pasajeros CONOCIDOS (OSError, OperationalError, InterfaceError:
            # reintentar sin límite) y los DESCONOCIDOS (un bug nuestro: no se
            # arregla esperando). B = desconocido → 5 intentos y DLQ.
            #
            # Pasajero: el mismo mensaje otra vez, esperando 1, 2, 4... hasta el
            # techo. Sin límite de intentos: rendirse sería perder la venta.
            # Si la DLQ falla (Postgres caído), también cae aquí y se reintenta.
            log.error("REINTENTO en %.0fs [p%d@%d] %s: %s",
                      espera, msg.partition, msg.offset, type(e).__name__, e)
            await asyncio.sleep(espera)
            espera = min(espera * 2, settings.reintento_espera_max_s)


async def main() -> None:
    consumer = AIOKafkaConsumer(
        settings.kafka_topic,
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=settings.kafka_group_id,
        # enable-auto-commit: false, como en el application.yml de ko2-kafka-events:
        # el marcapáginas sólo lo mueve la línea consumer.commit() de abajo.
        enable_auto_commit=False,
        # Un grupo NUEVO (sin marcapáginas guardado) empieza por el principio del
        # log, no por el final: así no se pierde lo publicado antes de arrancarlo.
        auto_offset_reset="earliest",
    )
    await consumer.start()
    log.info("Escuchando %s como grupo %s", settings.kafka_topic, settings.kafka_group_id)
    try:
        async for msg in consumer:
            await procesar_con_reintentos(msg)

            # Para probar la idea 2 de la fase 0: el evento ya está en Postgres
            # y el proceso muere ANTES del ack. Al relanzar, Kafka lo entrega
            # otra vez y debe salir "DUPLICADO". Sólo para pruebas.
            if os.getenv("CAER_ANTES_DEL_ACK") == "1":
                log.critical("CAER_ANTES_DEL_ACK: el proceso muere sin hacer el ack")
                os._exit(1)

            # El ack. offset + 1: se guarda la posición del SIGUIENTE a leer.
            try:
                await consumer.commit({TopicPartition(msg.topic, msg.partition): msg.offset + 1})
            except CommitFailedError as e:
                # Pasa si los reintentos duraron más que max_poll_interval (5 min):
                # Kafka dio al worker por muerto y repartió las particiones. El
                # mensaje se volverá a entregar y la idempotencia lo ignorará.
                log.warning("No se pudo confirmar [p%d@%d]: %s", msg.partition, msg.offset, e)
    finally:
        await consumer.stop()
        await engine.dispose()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    logging.getLogger("aiokafka").setLevel(logging.WARNING)
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Parado con Ctrl+C")
