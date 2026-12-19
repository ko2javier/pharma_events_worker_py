# tests/test_procesar.py — lo que hace el worker con UN mensaje
#
# Contra un Postgres de verdad (tests/conftest.py), sin Kafka: el mensaje se
# fabrica a mano con conftest.mensaje(). Lo de Kafka (offsets, reentregas)
# está en test_kafka.py.
#
# Cada test es una de las ideas de la fase 0, y si se rompe la idea, se pone
# rojo. Por eso todos miran LAS TABLAS, no el log.

import pytest
from sqlalchemy import text

import app.worker
from app.worker import PROYECCIONES, procesar_con_reintentos
from tests.conftest import evento, filas, mensaje, venta


@pytest.fixture(autouse=True)
def un_reintento_es_un_fallo(monkeypatch):
    """En estos tests NADA debería reintentarse, salvo en los tres del final
    (los fallos pasajeros), que lo sustituyen por su propio sleep_falso.

    Sin esto, un fallo permanente mal clasificado no ponía el test en rojo: lo
    dejaba colgado para siempre, reintentando (lo que vio el revisor el 09/12).
    Ahora el primer reintento revienta el test con un mensaje claro."""
    async def reintento_inesperado(segundos):
        raise AssertionError("se reintentó un mensaje que debía ir a la DLQ")

    monkeypatch.setattr(app.worker, "dormir", reintento_inesperado)


# ── Idea 3: idempotencia ────────────────────────────────────────────────

async def test_una_venta_se_guarda_y_queda_marcada(engine):
    e = venta(venta_id=7, cantidad=3)
    await procesar_con_reintentos(mensaje(e))

    assert await filas(engine, "SELECT venta_id, cantidad, vendedor FROM ventas_lineas") == [(7, 3, "jabier")]
    assert await filas(engine, "SELECT event_id::text FROM eventos_procesados") == [(e["event_id"],)]


async def test_el_mismo_evento_dos_veces_cuenta_una(engine):
    # La reentrega de Kafka: MISMO event_id, otro offset.
    e = venta(venta_id=7)
    await procesar_con_reintentos(mensaje(e))
    await procesar_con_reintentos(mensaje(e))

    assert await filas(engine, "SELECT count(*) FROM ventas_lineas") == [(1,)]
    assert await filas(engine, "SELECT count(*) FROM eventos_procesados") == [(1,)]
    assert await filas(engine, "SELECT count(*) FROM eventos_fallidos") == [(0,)]


async def test_si_falla_la_proyeccion_tampoco_queda_la_marca(engine):
    # La transacción: dos eventos DISTINTOS con el mismo venta_id. El segundo
    # pasa la idempotencia (event_id nuevo) pero choca con la PRIMARY KEY de
    # ventas_lineas. Si la marca y la venta fueran en transacciones separadas,
    # su event_id quedaría en eventos_procesados sin venta: la pérdida
    # silenciosa de la fase 0.
    primero, segundo = venta(venta_id=7), venta(venta_id=7)
    await procesar_con_reintentos(mensaje(primero))
    await procesar_con_reintentos(mensaje(segundo))

    assert await filas(engine, "SELECT event_id::text FROM eventos_procesados") == [(primero["event_id"],)]
    [(event_id, error)] = await filas(engine, "SELECT event_id::text, error FROM eventos_fallidos")
    assert event_id == segundo["event_id"]
    assert error.startswith("IntegrityError")


# ── Idea 4: lo que falla siempre va a la DLQ ────────────────────────────

async def test_un_dato_que_incumple_el_contrato_va_a_la_dlq(engine):
    e = venta(venta_id=7)
    e["data"]["cantidad"] = "tres"
    await procesar_con_reintentos(mensaje(e, offset=41))

    [(event_id, offset, error)] = await filas(engine, 'SELECT event_id::text, "offset", error FROM eventos_fallidos')
    assert (event_id, offset) == (e["event_id"], 41)
    assert error.startswith("ValidationError")
    # Y no deja rastro en ningún otro sitio.
    assert await filas(engine, "SELECT count(*) FROM ventas_lineas") == [(0,)]
    assert await filas(engine, "SELECT count(*) FROM eventos_procesados") == [(0,)]


async def test_bytes_que_no_son_json_van_a_la_dlq_sin_event_id(engine):
    await procesar_con_reintentos(mensaje(b"esto no es json {"))

    [(event_id, texto, error)] = await filas(engine, "SELECT event_id, mensaje, error FROM eventos_fallidos")
    assert event_id is None
    assert texto == "esto no es json {"
    assert error.startswith("MensajeIlegible: JSONDecodeError")


async def test_una_fecha_sin_zona_horaria_va_a_la_dlq(engine):
    # La trampa del activity_log que el contrato prohíbe: hora local sin zona.
    await procesar_con_reintentos(mensaje(venta(occurred_at="2026-12-09T18:42:07")))

    [(error,)] = await filas(engine, "SELECT error FROM eventos_fallidos")
    assert "occurred_at" in error


async def test_un_tipo_de_evento_que_no_esta_en_el_contrato_va_a_la_dlq(engine):
    await procesar_con_reintentos(mensaje(evento("user.login", {})))

    [(error,)] = await filas(engine, "SELECT error FROM eventos_fallidos")
    assert "event_type" in error


async def test_el_mismo_mensaje_malo_releido_no_se_duplica_en_la_dlq(engine):
    # El worker cae entre guardar en la DLQ y el ack: Kafka lo entrega otra vez
    # en el MISMO offset.
    await procesar_con_reintentos(mensaje(b"basura", offset=5))
    await procesar_con_reintentos(mensaje(b"basura", offset=5))

    assert await filas(engine, "SELECT count(*) FROM eventos_fallidos") == [(1,)]


# Los mensajes que atascaban la partición el 09/12. Cada uno debe acabar en la
# DLQ a la primera, sin reintento (la fixture del principio lo vigila).
@pytest.mark.parametrize("valor, clave", [
    (None, "8470001234567"),                                  # sin contenido (tombstone)
    (b"\xff\xfe", "8470001234567"),                           # no es UTF-8
    (b"[" * 100_000, "8470001234567"),                        # JSON anidado: RecursionError
    (b'{"n": ' + b"1" * 5000 + b"}", "8470001234567"),       # 5.000 cifras: ValueError
    (b'{"event_id": "a\x00b"}', "8470001234567"),            # \x00 en el mensaje
    (b"basura", "847000\x001234567"),                         # \x00 en la clave
], ids=["vacio", "no-utf8", "json-anidado", "numero-enorme", "nul-en-mensaje", "nul-en-clave"])
async def test_un_mensaje_ilegible_va_a_la_dlq_sin_atascarse(engine, valor, clave):
    await procesar_con_reintentos(mensaje(valor, clave=clave))

    [(guardado, clave_guardada, error)] = await filas(engine, "SELECT mensaje, clave, error FROM eventos_fallidos")
    assert error.startswith("MensajeIlegible")
    # El \x00 se guarda escrito (cuatro letras), no se pierde ni rompe el INSERT.
    assert "\x00" not in guardado + clave_guardada
    if b"\x00" in (valor or b""):
        assert "\\x00" in guardado
    if "\x00" in clave:
        assert clave_guardada == "847000\\x001234567"
    assert await filas(engine, "SELECT count(*) FROM eventos_procesados") == [(0,)]


async def test_un_event_id_que_no_es_uuid_va_a_la_dlq_sin_event_id(engine):
    # Antes, el CAST(... AS UUID) de la DLQ reventaba con él: el mensaje no
    # entraba ni en la DLQ y se reintentaba para siempre.
    await procesar_con_reintentos(mensaje(venta(event_id="no-es-uuid")))

    [(event_id, error)] = await filas(engine, "SELECT event_id, error FROM eventos_fallidos")
    assert event_id is None
    assert "event_id" in error


# Lo que el contrato admite pero la tabla no. Pydantic lo deja pasar (el
# contrato no fija longitudes ni rangos) y lo rechaza Postgres: llega como
# DBAPIError y lo que lo hace permanente es su SQLSTATE (22xxx).
@pytest.mark.parametrize("data, sobre, error_postgres", [
    ({"nameproducto": "a" * 300}, {}, "StringDataRightTruncationError"),  # VARCHAR(255)
    ({}, {"username": "a" * 101}, "StringDataRightTruncationError"),      # vendedor VARCHAR(100)
    ({"cantidad": 2**31}, {}, "DataError"),                               # INTEGER
    ({"venta_id": 2**63}, {}, "DataError"),                               # BIGINT
    ({"importe": 10**12}, {}, "NumericValueOutOfRangeError"),             # NUMERIC(10,2)
    ({"nameproducto": "a\x00b"}, {}, "CharacterNotInRepertoireError"),    # \x00 en un texto
], ids=["nombre-300", "username-101", "cantidad-int32", "venta_id-int64", "importe-enorme", "nul-en-nombre"])
async def test_un_dato_que_no_cabe_en_la_tabla_va_a_la_dlq(engine, data, sobre, error_postgres):
    e = venta(venta_id=7, **sobre)
    e["data"] |= data
    await procesar_con_reintentos(mensaje(e))

    [(event_id, error)] = await filas(engine, "SELECT event_id::text, error FROM eventos_fallidos")
    assert event_id == e["event_id"]
    assert error.startswith("DBAPIError")
    assert error_postgres in error
    assert "\x00" not in error
    assert await filas(engine, "SELECT count(*) FROM ventas_lineas") == [(0,)]
    assert await filas(engine, "SELECT count(*) FROM eventos_procesados") == [(0,)]


# ── Las proyecciones ────────────────────────────────────────────────────

async def test_cancelar_marca_la_venta_sin_borrarla(engine):
    await procesar_con_reintentos(mensaje(venta(venta_id=7)))
    await procesar_con_reintentos(mensaje(evento("sale.cancelled", {
        "venta_id": 7, "codigo": "8470001234567", "nameproducto": "Paracetamol 1g",
        "cantidad": 2, "importe": 7.0, "responsable": "jabier",
    })))

    [(venta_id, cancelada)] = await filas(engine, "SELECT venta_id, cancelada_en IS NOT NULL FROM ventas_lineas")
    assert (venta_id, cancelada) == (7, True)


async def test_cancelar_una_venta_que_no_existe_va_a_la_dlq(engine):
    await procesar_con_reintentos(mensaje(evento("sale.cancelled", {
        "venta_id": 999, "codigo": "8470001234567", "nameproducto": "x",
        "cantidad": 1, "importe": 1.0, "responsable": "jabier",
    })))

    [(error,)] = await filas(engine, "SELECT error FROM eventos_fallidos")
    assert error.startswith("EventoImposible")


async def test_el_stock_se_sobrescribe_no_se_suma(engine):
    # Cantidades ABSOLUTAS (contrato): el último evento manda.
    for antes, despues, motivo in [(40, 38, "venta"), (38, 35, "venta"), (35, 54, "reposicion")]:
        await procesar_con_reintentos(mensaje(evento("stock.changed", {
            "codigo": "8470001234567", "cantidad_anterior": antes,
            "cantidad_nueva": despues, "motivo": motivo,
        })))

    assert await filas(engine, "SELECT cantidad, ultimo_motivo FROM stock_actual") == [(54, "reposicion")]


async def test_un_evento_de_articulo_se_marca_sin_proyectar(engine):
    e = evento("article.retired", {"id": 1, "codigo": "8470001234567", "nombre": "x"})
    await procesar_con_reintentos(mensaje(e))

    assert await filas(engine, "SELECT event_type FROM eventos_procesados") == [("article.retired",)]
    assert await filas(engine, "SELECT count(*) FROM eventos_fallidos") == [(0,)]


# ── Idea 4, la otra mitad: lo pasajero se reintenta, no se salta ────────

async def test_un_fallo_pasajero_se_reintenta_hasta_que_entra(engine, monkeypatch):
    # Simula "Postgres caído" las dos primeras veces. sleep se sustituye para
    # que el test no espere de verdad, y de paso apunta las esperas.
    procesar_de_verdad = app.worker.procesar
    intentos, esperas = [], []

    async def procesar_que_falla_dos_veces(msg):
        intentos.append(1)
        if len(intentos) <= 2:
            raise ConnectionRefusedError("Postgres caído (simulado)")
        await procesar_de_verdad(msg)

    async def sleep_falso(segundos):
        esperas.append(segundos)

    monkeypatch.setattr(app.worker, "procesar", procesar_que_falla_dos_veces)
    monkeypatch.setattr(app.worker, "dormir", sleep_falso)

    await procesar_con_reintentos(mensaje(venta(venta_id=7)))

    assert len(intentos) == 3
    assert esperas == [1.0, 2.0]                     # espera creciente
    assert await filas(engine, "SELECT count(*) FROM ventas_lineas") == [(1,)]
    assert await filas(engine, "SELECT count(*) FROM eventos_fallidos") == [(0,)]   # NO fue a la DLQ


async def test_la_espera_entre_reintentos_tiene_techo(engine, monkeypatch):
    # Falla 10 veces y luego entra. El techo es reintento_espera_max_s (30 s).
    esperas = []

    async def siempre_falla(msg):
        if len(esperas) < 10:
            raise OSError("red caída (simulado)")

    async def sleep_falso(segundos):
        esperas.append(segundos)

    monkeypatch.setattr(app.worker, "procesar", siempre_falla)
    monkeypatch.setattr(app.worker, "dormir", sleep_falso)

    await procesar_con_reintentos(mensaje(venta()))

    assert esperas == [1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0, 30.0, 30.0, 30.0]


async def test_una_caida_real_de_postgres_se_reintenta(engine, monkeypatch):
    # Los dos tests de arriba simulan la caída con un OSError. Éste la provoca
    # de verdad: Postgres corta la conexión A MITAD de la transacción del evento
    # (pg_terminate_backend, lo mismo que pasa si el contenedor se reinicia).
    # Llega como DBAPIError, la MISMA clase que un dato que no cabe: si la regla
    # mirase la clase y no el SQLSTATE (08003), esta venta acabaría en la DLQ.
    proyectar_de_verdad = PROYECCIONES["sale.registered"]
    intentos, esperas = [], []

    async def proyectar_cortando_la_conexion(session, sobre):
        intentos.append(1)
        if len(intentos) == 1:
            await session.execute(text("SELECT pg_terminate_backend(pg_backend_pid())"))
        await proyectar_de_verdad(session, sobre)

    async def sleep_falso(segundos):
        esperas.append(segundos)

    monkeypatch.setitem(PROYECCIONES, "sale.registered", proyectar_cortando_la_conexion)
    monkeypatch.setattr(app.worker, "dormir", sleep_falso)

    await procesar_con_reintentos(mensaje(venta(venta_id=7)))

    assert len(intentos) == 2
    assert esperas == [1.0]
    assert await filas(engine, "SELECT venta_id FROM ventas_lineas") == [(7,)]
    assert await filas(engine, "SELECT count(*) FROM eventos_procesados") == [(1,)]
    assert await filas(engine, "SELECT count(*) FROM eventos_fallidos") == [(0,)]   # NO fue a la DLQ
