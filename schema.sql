-- schema.sql — tablas del worker de eventos de pharma
--
-- Igual que en pharma_back_py (ddl-auto=none): el esquema lo manda este
-- fichero, no SQLAlchemy. Los modelos de app/modelos.py sólo lo describen.
--
-- Tres grupos de tablas:
--   1. eventos_procesados  -> la idempotencia (idea 3 de la fase 0)
--   2. eventos_fallidos    -> la DLQ en Postgres (idea 4)
--   3. ventas_lineas, stock_actual -> lo que el worker calcula (las "proyecciones")

-- ── 1. Idempotencia ─────────────────────────────────────────────────────
-- Un event_id sólo puede entrar UNA vez: lo garantiza la PRIMARY KEY, no un if
-- del código. Se inserta en la MISMA transacción que la proyección.
CREATE TABLE eventos_procesados (
    event_id      UUID         PRIMARY KEY,
    event_type    VARCHAR(40)  NOT NULL,
    topic         VARCHAR(100) NOT NULL,
    particion     INTEGER      NOT NULL,
    "offset"      BIGINT       NOT NULL,   -- entre comillas: OFFSET es palabra reservada de SQL
    procesado_en  TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- ── 2. DLQ ──────────────────────────────────────────────────────────────
-- Los eventos que fallan SIEMPRE (dato malo). Se guarda el mensaje tal cual
-- llegó, en texto: si no se pudo leer como JSON, tampoco cabría en un JSONB.
-- Kafka lo borraría a las 168 h; aquí se queda hasta que alguien lo mire.
CREATE TABLE eventos_fallidos (
    id            BIGSERIAL    PRIMARY KEY,
    event_id      UUID,                    -- NULL si ni siquiera se pudo leer
    topic         VARCHAR(100) NOT NULL,
    particion     INTEGER      NOT NULL,
    "offset"      BIGINT       NOT NULL,
    clave         TEXT,                    -- la clave del mensaje (el codigo del artículo)
    mensaje       TEXT         NOT NULL,
    error         TEXT         NOT NULL,
    fallido_en    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    -- El mismo mensaje no entra dos veces en la DLQ (si el worker cae justo
    -- después de guardarlo aquí y antes del ack, lo volverá a leer).
    UNIQUE (topic, particion, "offset")
);

-- ── 3. Proyecciones ─────────────────────────────────────────────────────

-- Una fila por línea de venta (sale.registered). sale.cancelled no borra:
-- marca cancelada_en, igual que el borrado lógico de artículos en pharma.
CREATE TABLE ventas_lineas (
    venta_id      BIGINT        PRIMARY KEY,   -- el id de la venta en pharma
    ticket_id     UUID          NOT NULL,      -- agrupa las líneas de un carrito
    codigo        VARCHAR(13)   NOT NULL,
    nameproducto  VARCHAR(255)  NOT NULL,
    cantidad      INTEGER       NOT NULL,
    importe       NUMERIC(10,2) NOT NULL,      -- total de la línea, en euros
    vendedor      VARCHAR(100)  NOT NULL,
    vendida_en    TIMESTAMPTZ   NOT NULL,      -- occurred_at del evento, en UTC
    cancelada_en  TIMESTAMPTZ
);
CREATE INDEX idx_ventas_lineas_codigo     ON ventas_lineas (codigo);
CREATE INDEX idx_ventas_lineas_vendida_en ON ventas_lineas (vendida_en);

-- El último stock conocido de cada artículo (stock.changed). El contrato manda
-- cantidades ABSOLUTAS, no deltas: el evento trae cantidad_nueva y se
-- sobrescribe, así un evento perdido no deja el número torcido para siempre.
CREATE TABLE stock_actual (
    codigo          VARCHAR(13) PRIMARY KEY,
    cantidad        INTEGER     NOT NULL,
    ultimo_motivo   VARCHAR(20) NOT NULL,      -- venta / cancelacion / ajuste / reposicion
    actualizado_en  TIMESTAMPTZ NOT NULL
);
