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
import signal
import uuid

from aiokafka import AIOKafkaConsumer, ConsumerRecord, TopicPartition
from aiokafka.errors import CommitFailedError
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.config import get_settings
from app.database import Session, engine
from app.eventos import Sobre
from app.proyecciones import PROYECCIONES, EventoImposible

log = logging.getLogger("worker")
settings = get_settings()

# ── Qué es un fallo PERMANENTE ──────────────────────────────────────────
# Sólo los permanentes van a la DLQ. Todo lo demás (Postgres caído, red, un bug
# nuestro) se trata como PASAJERO y se reintenta sin saltar el evento: un
# evento atascado se ve (el LAG sube, el log grita); uno mandado a la DLQ por
# error no lo ve nadie. Ante la duda, atascarse.
#
# INCORRECTO (hasta el 11/12): una lista de clases de excepción.
#     FALLOS_PERMANENTES = (UnicodeDecodeError, json.JSONDecodeError,
#         ValidationError, IntegrityError, DataError, EventoImposible)
# Tenía dos agujeros, los dos medidos, y los dos atascaban la partición para
# siempre (el mensaje malo se reintentaba sin fin y nada de detrás avanzaba):
#   - Al leer: un mensaje vacío (AttributeError), un JSON anidado 100.000
#     veces (RecursionError) o un número de 5.000 cifras (ValueError) no
#     estaban en la lista. Siempre faltará alguno: la lista no cierra nunca.
#   - En la base: SQLAlchemy con asyncpg NO lanza DataError. Un nombre de 300
#     letras, un int fuera de rango o un \x00 llegan como DBAPIError a secas,
#     la MISMA clase que una caída de conexión. Por la clase no se distinguen.


class MensajeIlegible(Exception):
    """Los bytes no llegan a ser un Sobre: vacíos, no son texto, no son JSON o
    no cumplen el contrato. Leer no toca nada de fuera (ni base ni red), así
    que el mismo mensaje fallará igual en cada reintento."""


def leer(msg: ConsumerRecord) -> Sobre:
    if msg.value is None:
        raise MensajeIlegible("mensaje sin contenido (value nulo)")
    try:
        return Sobre.model_validate(json.loads(msg.value.decode("utf-8")))
    except Exception as e:
        # CUALQUIER excepción, no una lista: si leer falla, falla siempre.
        raise MensajeIlegible(f"{type(e).__name__}: {e}") from e


def es_permanente(e: Exception) -> bool:
    """True si reintentar no puede arreglarlo (→ DLQ); False si hay que
    reintentar el mismo mensaje."""
    if isinstance(e, (MensajeIlegible, ValidationError, EventoImposible)):
        # ValidationError: el "data" de cada tipo, que se valida en proyecciones.py.
        return True
    if isinstance(e, DBAPIError):
        # La base distingue lo que la clase no distingue: el SQLSTATE, el código
        # de error estándar de SQL (el mismo en cualquier Postgres). Medido:
        #   22001 texto demasiado largo   22003 número fuera de rango
        #   22021 un \x00 en un texto     22000 int que no cabe en la columna
        #   23505 venta_id repetido       08003 la conexión se cortó
        # Clase 22 (el valor no cabe) y 23 (choca con una restricción): el dato
        # es malo. Cualquier otra (08 conexión, 57 Postgres apagándose,
        # 40 deadlock, 53 disco lleno): pasajero.
        sqlstate = getattr(e.orig, "sqlstate", None) or ""
        return sqlstate[:2] in ("22", "23")
    return False


async def procesar(msg: ConsumerRecord) -> None:
    """Procesa UN mensaje. Si lanza una excepción, es_permanente() decide si el
    mensaje es malo (DLQ) o hay que reintentar."""
    sobre = leer(msg)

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


def _sin_nul(s: str) -> str:
    # Postgres no admite el carácter \x00 dentro de un texto (SQLSTATE 22021).
    # Se guarda escrito, como las cuatro letras \x00, para que se vea que venía.
    return s.replace("\x00", "\\x00")


def _event_id_de(texto: str) -> str | None:
    """El event_id si el mensaje lo trae y es un UUID de verdad; si no, None."""
    try:
        return str(uuid.UUID(json.loads(texto)["event_id"]))
    except Exception:
        # No es JSON, no es un objeto, no trae event_id, o no es un UUID
        # ("no-es-uuid" rompía el CAST de abajo y atascaba la DLQ misma).
        return None


async def a_la_dlq(msg: ConsumerRecord, error: Exception) -> None:
    """Guarda el mensaje malo en eventos_fallidos, en una transacción NUEVA: la
    del evento ya se deshizo al saltar la excepción.

    Tiene que poder guardar CUALQUIER mensaje: si fallase con uno malo, ese
    mensaje se reintentaría para siempre, que es justo el atasco que la DLQ
    existe para evitar. Por eso ningún campo entra sin pasar por un arreglo."""
    texto = _sin_nul((msg.value or b"").decode("utf-8", errors="replace"))

    async with Session() as session, session.begin():
        await session.execute(
            text("""
                INSERT INTO eventos_fallidos (event_id, topic, particion, "offset", clave, mensaje, error)
                VALUES (CAST(:event_id AS UUID), :topic, :particion, :offset, :clave, :mensaje, :error)
                ON CONFLICT (topic, particion, "offset") DO NOTHING
            """),
            {
                "event_id": _event_id_de(texto),
                "topic": msg.topic,
                "particion": msg.partition,
                "offset": msg.offset,
                "clave": _sin_nul(msg.key.decode("utf-8", errors="replace")) if msg.key else None,
                "mensaje": texto,
                "error": _sin_nul(f"{type(error).__name__}: {error}")[:2000],
            },
        )
    log.warning("DLQ [p%d@%d] %s: %s", msg.partition, msg.offset,
                type(error).__name__, " | ".join(str(error).splitlines()))


# Un nombre propio para la espera, y no asyncio.sleep directamente: así los
# tests la sustituyen sin tocar el asyncio.sleep de todo el proceso (que usan
# también aiokafka y asyncpg por dentro).
dormir = asyncio.sleep


async def procesar_con_reintentos(msg: ConsumerRecord) -> None:
    """No vuelve hasta que el mensaje está procesado o en la DLQ."""
    espera = 1.0
    while True:
        try:
            try:
                await procesar(msg)
            except Exception as e:
                if not es_permanente(e):
                    raise           # al except de fuera: se reintenta
                # El event_id de un mensaje malo NO queda en eventos_procesados
                # (la transacción se deshizo), sólo en la DLQ.
                await a_la_dlq(msg, e)
            return
        except Exception as e:
            # PENDIENTE (opción B, 09/12, aplazada por Jabier): aquí llegan
            # mezclados los pasajeros CONOCIDOS (la base caída o la red:
            # reintentar sin límite) y los DESCONOCIDOS (un bug nuestro: no se
            # arregla esperando). B = desconocido → 5 intentos y DLQ.
            # OJO al hacerla: una caída real de Postgres llega como DBAPIError
            # con SQLSTATE 08003, no como OperationalError ni InterfaceError
            # (medido el 11/12 con pg_terminate_backend). Separar por clase de
            # excepción mandaría ventas buenas a la DLQ: hay que mirar el SQLSTATE.
            #
            # Pasajero: el mismo mensaje otra vez, esperando 1, 2, 4... hasta el
            # techo. Sin límite de intentos: rendirse sería perder la venta.
            # Si la DLQ falla (Postgres caído), también cae aquí y se reintenta.
            log.error("REINTENTO en %.0fs [p%d@%d] %s: %s",
                      espera, msg.partition, msg.offset, type(e).__name__, e)
            await dormir(espera)
            espera = min(espera * 2, settings.reintento_espera_max_s)


def parar_con_sigterm() -> None:
    """Hace que SIGTERM cancele la tarea principal, como Ctrl+C.

    `docker stop` (y cada despliegue) manda SIGTERM. Sin esto Python muere en
    seco: el finally de main() no corre, consumer.stop() no se llama y el grupo
    no se despide; el broker tarda en darse cuenta y el siguiente arranque
    espera a ese reparto. Cancelando la tarea, el finally sí corre. Los offsets
    ya van confirmados a mano tras cada mensaje, así que no se pierde nada: un
    mensaje a medias se rehace y la idempotencia lo ignora."""
    try:
        asyncio.get_running_loop().add_signal_handler(
            signal.SIGTERM, asyncio.current_task().cancel)
    except NotImplementedError:
        pass  # Windows no lo soporta; allí sólo se usa en desarrollo (Ctrl+C)


async def main() -> None:
    parar_con_sigterm()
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
    except asyncio.CancelledError:
        log.info("Parado con SIGTERM")
