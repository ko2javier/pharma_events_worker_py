# tests/test_kafka.py — el worker entero, con un Kafka de verdad
#
# Aquí sí pasa todo por el broker: se publica con un productor, se arranca
# app.worker.main() como tarea y se mira qué queda en Postgres y qué
# marcapáginas guardó Kafka. Es lo único que test_procesar.py no puede ver:
# las ideas 1 y 2 de la fase 0.
#
# Cada test usa un topic y un grupo propios (uuid), así no se pisan.

import asyncio
import json
import uuid

import pytest
from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.errors import GroupCoordinatorNotAvailableError

import app.worker
from tests.conftest import evento, filas, venta


async def publicar(kafka: str, topic: str, mensajes: list[dict | bytes]) -> None:
    productor = AIOKafkaProducer(bootstrap_servers=kafka)
    await productor.start()
    try:
        for m in mensajes:
            valor = m if isinstance(m, bytes) else json.dumps(m).encode()
            codigo = m["data"]["codigo"] if isinstance(m, dict) else "8470001234567"
            await productor.send_and_wait(topic, value=valor, key=codigo.encode())
    finally:
        await productor.stop()


async def marcapaginas(kafka: str, topic: str, grupo: str) -> int:
    """La suma de los offsets confirmados de un grupo en todas las particiones
    del topic: cuántos mensajes da Kafka por leídos a ese grupo. Es lo mismo
    que la columna CURRENT-OFFSET de kafka-consumer-groups.sh --describe.

    INCORRECTO (primera versión, se quedaba en 0 para siempre):
        consumidor = AIOKafkaConsumer(bootstrap_servers=kafka, group_id=grupo)
        for p in consumidor.partitions_for_topic(topic) or (): ...
    Un consumidor que no se suscribe al topic nunca pide sus metadatos, así
    que partitions_for_topic() devolvía None y el bucle no sumaba nada. El
    worker sí había procesado y confirmado los tres mensajes (se vio en el log).
    """
    admin = AIOKafkaAdminClient(bootstrap_servers=kafka)
    await admin.start()
    try:
        try:
            offsets = await admin.list_consumer_group_offsets(grupo)
        except GroupCoordinatorNotAvailableError:
            # Broker recién arrancado: aún no existe __consumer_offsets, el topic
            # interno donde Kafka guarda los marcapáginas. Para esperar() es
            # "todavía no", no un fallo.
            return 0
        return sum(o.offset for tp, o in offsets.items() if tp.topic == topic and o.offset >= 0)
    finally:
        await admin.close()


async def esperar(condicion, segundos: float = 60) -> None:
    """Repite condicion() hasta que dé True. Un consumidor tarda unos segundos
    en unirse al grupo y recibir particiones: no se puede mirar al instante."""
    async with asyncio.timeout(segundos):
        while not await condicion():
            await asyncio.sleep(0.5)


@pytest.fixture
def arrancar_worker(kafka, monkeypatch):
    """Devuelve una función que arranca app.worker.main() contra este Kafka con
    el topic y el grupo que se le digan, y la para al acabar el test."""
    tareas = []

    async def arrancar(topic: str, grupo: str) -> asyncio.Task:
        monkeypatch.setattr(app.worker.settings, "kafka_bootstrap", kafka)
        monkeypatch.setattr(app.worker.settings, "kafka_topic", topic)
        monkeypatch.setattr(app.worker.settings, "kafka_group_id", grupo)
        tarea = asyncio.create_task(app.worker.main())
        tareas.append(tarea)
        return tarea

    yield arrancar

    # Red de seguridad: si un test falla antes de su parar(), el worker no se
    # queda vivo. Cancelar una tarea ya terminada no hace nada.
    for t in tareas:
        t.cancel()


async def parar(tarea: asyncio.Task) -> None:
    tarea.cancel()
    try:
        await tarea
    except asyncio.CancelledError:
        pass


async def test_procesa_y_mueve_el_marcapaginas(engine, kafka, arrancar_worker):
    topic, grupo = f"t-{uuid.uuid4()}", f"g-{uuid.uuid4()}"
    await publicar(kafka, topic, [
        venta(venta_id=1),
        evento("stock.changed", {"codigo": "8470009876543", "cantidad_anterior": 10,
                                 "cantidad_nueva": 8, "motivo": "venta"}),
        b"basura",
    ])

    tarea = await arrancar_worker(topic, grupo)
    try:
        # Idea 2: el marcapáginas llega a 3 SÓLO si los tres se procesaron
        # (el malo también: está en la DLQ, y por eso se puede avanzar).
        await esperar(lambda: _igual(marcapaginas(kafka, topic, grupo), 3))
    finally:
        await parar(tarea)

    assert await filas(engine, "SELECT venta_id FROM ventas_lineas") == [(1,)]
    assert await filas(engine, "SELECT codigo, cantidad FROM stock_actual") == [("8470009876543", 8)]
    assert await filas(engine, "SELECT count(*) FROM eventos_fallidos") == [(1,)]


async def test_releer_los_mismos_eventos_no_duplica_nada(engine, kafka, arrancar_worker):
    # Lo que pasa tras caer entre el commit de Postgres y el ack: Kafka vuelve
    # a entregar eventos ya guardados. Se provoca con un grupo NUEVO, que
    # empieza por el principio del log (auto_offset_reset="earliest") y por
    # tanto recibe otra vez TODO lo que el primero ya procesó.
    topic = f"t-{uuid.uuid4()}"
    await publicar(kafka, topic, [venta(venta_id=1), venta(venta_id=2), b"basura"])

    for grupo in (f"g1-{uuid.uuid4()}", f"g2-{uuid.uuid4()}"):
        tarea = await arrancar_worker(topic, grupo)
        try:
            await esperar(lambda: _igual(marcapaginas(kafka, topic, grupo), 3))
        finally:
            await parar(tarea)

    # Dos pasadas completas por los mismos 3 mensajes, y en la base lo de una.
    assert await filas(engine, "SELECT count(*) FROM ventas_lineas") == [(2,)]
    assert await filas(engine, "SELECT count(*) FROM eventos_procesados") == [(2,)]
    assert await filas(engine, "SELECT count(*) FROM eventos_fallidos") == [(1,)]


async def test_un_worker_relanzado_sigue_donde_lo_dejo(engine, kafka, arrancar_worker, monkeypatch):
    # Idea 1: el marcapáginas es del GRUPO y lo guarda Kafka, no el proceso.
    # Se procesa un lote, se para el worker, llega otro lote, y al relanzarlo
    # con el MISMO grupo sólo lee lo nuevo.
    topic, grupo = f"t-{uuid.uuid4()}", f"g-{uuid.uuid4()}"

    await publicar(kafka, topic, [venta(venta_id=1)])
    tarea = await arrancar_worker(topic, grupo)
    try:
        await esperar(lambda: _igual(marcapaginas(kafka, topic, grupo), 1))
    finally:
        await parar(tarea)

    # En la segunda pasada se apunta cada mensaje que el worker recibe. Mirar
    # sólo la base no serviría: si releyera el primero, la idempotencia lo
    # ignoraría y las tablas saldrían igual.
    recibidos = []
    procesar_de_verdad = app.worker.procesar

    async def procesar_apuntando(msg):
        recibidos.append(json.loads(msg.value)["data"]["venta_id"])
        await procesar_de_verdad(msg)

    monkeypatch.setattr(app.worker, "procesar", procesar_apuntando)

    await publicar(kafka, topic, [venta(venta_id=2)])
    tarea = await arrancar_worker(topic, grupo)
    try:
        await esperar(lambda: _igual(marcapaginas(kafka, topic, grupo), 2))
    finally:
        await parar(tarea)

    assert recibidos == [2]
    assert await filas(engine, "SELECT count(*) FROM ventas_lineas") == [(2,)]


async def test_un_mensaje_atascado_no_mueve_el_marcapaginas(engine, kafka, arrancar_worker, monkeypatch):
    # Idea 2 al revés: mientras el evento NO está guardado, el marcapáginas NO
    # se mueve, por mucho rato que el worker lleve con él. Los tres de arriba
    # sólo miran que avance cuando todo va bien, y eso también lo cumple un
    # worker que hace el ack ANTES de procesar o con el auto-commit encendido:
    # los dos perderían el evento si el proceso muere a mitad (lo vio el revisor
    # el 09/12). Éste es el que se pone rojo con cualquiera de los dos.
    topic, grupo = f"t-{uuid.uuid4()}", f"g-{uuid.uuid4()}"
    intentos = []

    async def postgres_caido(msg):
        intentos.append(1)
        raise OSError("Postgres caído (simulado)")

    async def espera_corta(segundos):
        await asyncio.sleep(0.1)

    monkeypatch.setattr(app.worker, "procesar", postgres_caido)
    monkeypatch.setattr(app.worker, "dormir", espera_corta)

    await publicar(kafka, topic, [venta(venta_id=1)])
    tarea = await arrancar_worker(topic, grupo)
    try:
        await esperar(lambda: _empezo(intentos))
        # Más que los 5 s a los que aiokafka confirma solo con el auto-commit
        # (auto_commit_interval_ms): si estuviera encendido, aquí ya habría
        # movido el marcapáginas a 1.
        await asyncio.sleep(6)
        assert await marcapaginas(kafka, topic, grupo) == 0
        assert len(intentos) > 10           # sigue reintentando: no se rindió
    finally:
        await parar(tarea)

    assert await filas(engine, "SELECT count(*) FROM eventos_fallidos") == [(0,)]   # ni lo saltó a la DLQ


async def _empezo(intentos: list) -> bool:
    return len(intentos) > 0


async def _igual(coro, esperado: int) -> bool:
    return await coro == esperado
