# tests/conftest.py — Postgres y Kafka de verdad, en Docker
#
# El @SpringBootTest + Testcontainers de Java. Montado igual que
# pharma_back_py/tests/integration/conftest.py, que ya resolvió las trampas de
# Windows (Ryuk, el bucle de eventos, driver=None): leer aquel para el porqué
# largo de cada una.

import asyncio
import json
import socket
import sys
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import datetime, timezone
from pathlib import Path

import asyncpg
import pytest
from aiokafka import ConsumerRecord
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool
from testcontainers.community.postgres import PostgresContainer
from testcontainers.core.config import testcontainers_config
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

import app.worker

# Ryuk falla al arrancar en Docker Desktop (medido en pharma el 13/10). En la
# CI, que es Linux, sigue encendido.
if sys.platform == "win32":
    testcontainers_config.ryuk_disabled = True

_ESQUEMA = Path(__file__).parent.parent / "schema.sql"
_BD = "pharma_events"
_TABLAS = "eventos_procesados, eventos_fallidos, ventas_lineas, stock_actual"


def pytest_asyncio_loop_factories(config, item):
    # SelectorEventLoop en todos los sistemas, como pharma (en Windows el de
    # por defecto sería Proactor; en Linux esto no cambia nada).
    return {"selector": asyncio.SelectorEventLoop}


# ── Contenedores: uno de cada, para toda la sesión ──────────────────────

@pytest.fixture(scope="session")
def postgres() -> Iterator[PostgresContainer]:
    contenedor = PostgresContainer("postgres:18.7-alpine", dbname=_BD, driver=None)
    contenedor.start()
    try:
        asyncio.run(_cargar_esquema(contenedor))
        yield contenedor
    finally:
        contenedor.stop()


async def _cargar_esquema(c: PostgresContainer) -> None:
    conexion = await asyncpg.connect(
        host=c.get_container_host_ip(), port=int(c.get_exposed_port(5432)),
        user=c.username, password=c.password, database=_BD,
    )
    try:
        await conexion.execute(_ESQUEMA.read_text(encoding="utf-8"))
    finally:
        await conexion.close()


def _puerto_libre() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def kafka() -> Iterator[str]:
    """Devuelve el bootstrap server ("localhost:PUERTO").

    NO se usa el KafkaContainer de testcontainers: está hecho para la imagen
    de Confluent, y aquí se prueba con la MISMA que el VPS, apache/kafka:3.7.0.

    El truco del puerto: Kafka contesta al cliente "búscame en <advertised>".
    Con un puerto aleatorio de Docker, el broker no sabe cuál le tocó y
    anunciaría uno que no existe fuera. Así que se elige un puerto libre ANTES
    y se usa el mismo dentro y fuera del contenedor.
    """
    puerto = _puerto_libre()
    contenedor = (
        DockerContainer("apache/kafka:3.7.0")
        .with_bind_ports(puerto, puerto)
        .with_env("KAFKA_NODE_ID", "1")
        .with_env("KAFKA_PROCESS_ROLES", "broker,controller")
        .with_env("KAFKA_LISTENERS", f"PLAINTEXT://0.0.0.0:{puerto},CONTROLLER://0.0.0.0:9093")
        .with_env("KAFKA_ADVERTISED_LISTENERS", f"PLAINTEXT://localhost:{puerto}")
        .with_env("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
        .with_env("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT")
        .with_env("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
        .with_env("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
        .with_env("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true")
        .with_env("KAFKA_NUM_PARTITIONS", "3")
        # Sin esto el primer consumidor espera 3 s a que "lleguen más" antes de
        # repartir particiones; en un test es tiempo muerto.
        .with_env("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
        .waiting_for(LogMessageWaitStrategy("Kafka Server started").with_startup_timeout(90))
    )
    contenedor.start()
    try:
        yield f"localhost:{puerto}"
    finally:
        contenedor.stop()


# ── Por test: engine contra el contenedor, tablas vacías ────────────────

@pytest.fixture
async def engine(postgres: PostgresContainer, monkeypatch) -> AsyncIterator[AsyncEngine]:
    """Vacía las tablas y hace que el worker use ESTA base.

    El worker abre sus sesiones con app.worker.Session; se sustituye ese nombre
    (monkeypatch lo devuelve a su sitio al acabar el test). Es el
    @MockBean / @DynamicPropertySource de Spring, en una línea.
    """
    url = (
        f"postgresql+asyncpg://{postgres.username}:{postgres.password}@"
        f"{postgres.get_container_host_ip()}:{postgres.get_exposed_port(5432)}/{_BD}"
    )
    eng = create_async_engine(url, poolclass=NullPool)
    async with eng.begin() as conexion:
        await conexion.execute(text(f"TRUNCATE {_TABLAS} RESTART IDENTITY"))
    monkeypatch.setattr(app.worker, "Session", async_sessionmaker(eng, expire_on_commit=False))
    try:
        yield eng
    finally:
        await eng.dispose()


async def filas(engine: AsyncEngine, sql: str) -> list:
    async with engine.connect() as conexion:
        return list((await conexion.execute(text(sql))).all())


# ── Fabricar eventos y mensajes ─────────────────────────────────────────

def evento(event_type: str, data: dict, **sobre) -> dict:
    """Un evento válido según el contrato; **sobre sustituye campos del sobre."""
    base = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "producer": "tests",
        "username": "jabier",
        "client_ip": "127.0.0.1",
        "ticket_id": str(uuid.uuid4()) if event_type.startswith("sale.") else None,
        "data": data,
    }
    return base | sobre


def venta(venta_id: int = 1, codigo: str = "8470001234567", cantidad: int = 2, **sobre) -> dict:
    return evento("sale.registered", {
        "venta_id": venta_id, "codigo": codigo, "nameproducto": "Paracetamol 1g",
        "cantidad": cantidad, "importe": 3.5 * cantidad, "dnicliente": "00000000T",
    }, **sobre)


_offset = iter(range(1_000_000))


def mensaje(valor: dict | bytes | None, offset: int | None = None, clave: str = "8470001234567") -> ConsumerRecord:
    """Lo que aiokafka entregaría al worker, sin pasar por Kafka. valor=None es
    un mensaje sin contenido (en Kafka, un "tombstone")."""
    cuerpo = valor if isinstance(valor, bytes) or valor is None else json.dumps(valor).encode()
    return ConsumerRecord(
        topic="pharma.events", partition=0,
        offset=next(_offset) if offset is None else offset,
        timestamp=0, timestamp_type=0, key=clave.encode(), value=cuerpo,
        checksum=None, serialized_key_size=len(clave),
        serialized_value_size=-1 if cuerpo is None else len(cuerpo), headers=(),
    )
