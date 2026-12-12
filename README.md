# pharma_events_worker_py

Kafka consumer for the sales and stock events of **KO2Pharma**, the pharmacy management app whose backend is [`pharma_back_py`](https://github.com/ko2javier/pharma_back_py). It reads business events from a single topic, `pharma.events`, and turns them into tables that can be queried: one row per sale line, and the latest known stock of each article.

The worker consumes the events published by `pharma_back_py` through a transactional outbox. `scripts/enviar_eventos.py` produces test events that follow the same contract, for local runs.

## What it guarantees

| Situation | Behaviour |
|---|---|
| The worker dies after saving an event but before committing the Kafka offset | Kafka delivers the event again, and it is ignored as a duplicate |
| The same event arrives twice | Its `event_id` is already in `eventos_procesados`: nothing is written twice |
| An event that can never be processed (unreadable bytes, contract violation, a value that does not fit its column, cancelling an unknown sale) | Saved with its error in `eventos_fallidos` (a dead-letter table), and the worker moves on |
| PostgreSQL is down, or the connection drops mid-transaction | The same event is retried with growing waits (1 s, 2 s, 4 s… up to 30 s), never skipped |

A bad value and a dropped connection reach the worker as the same exception class; the PostgreSQL error code (SQLSTATE class 22/23 versus anything else) is what tells them apart.

How it works:

- **Manual offset commit.** The offset is committed only after the database transaction succeeds (at-least-once delivery).
- **Idempotency in the same transaction.** The `event_id` marker and the projection are written in one transaction: either both are saved or neither is.
- **Ordering by article.** The partition key is the article code, so everything that happens to one article arrives in order.

## Run it locally

Requires Docker. Tested with Python 3.14.

```bash
docker compose up -d --wait          # Kafka on 127.0.0.1:9092, PostgreSQL on 127.0.0.1:5433
python -m venv .venv
.venv\Scripts\activate                      # Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt

python -m scripts.enviar_eventos carrito     # a 2-line ticket plus its stock changes
python -m scripts.enviar_eventos duplicado   # the same event twice
python -m scripts.enviar_eventos malo        # breaks the contract: goes to the dead-letter table
python -m app.worker
```

To see a crash before the offset commit, set `CAER_ANTES_DEL_ACK=1` before starting the worker, then start it again without that variable.

## Deployment

Every push to `main` runs the full pipeline: the tests (Testcontainers with real PostgreSQL and Kafka), then a Docker image pushed to `ghcr.io`, then a deploy to a VPS over SSH. The container joins the same Docker network as the Kafka broker and PostgreSQL, and waits until the worker logs that it is consuming before the deploy is marked as successful. Pull requests only run the tests. All configuration comes from environment variables in a file kept on the server, never in the repository. The compose file is in `deploy/compose.yml`.

## Layout

```
app/
  worker.py        consumer loop: retries, dead-letter table, offset commit
  eventos.py       the event contract (Pydantic models)
  proyecciones.py  what each event type writes
  config.py        settings (environment variables / .env)
  database.py      async SQLAlchemy engine
schema.sql         tables (loaded by PostgreSQL on first start)
Dockerfile         the image built by CI
deploy/compose.yml how it runs on the server
scripts/           test event producer
```

## Stack

Python · aiokafka · SQLAlchemy 2 (async) · asyncpg · Pydantic · PostgreSQL 18 · Apache Kafka 3.7 (KRaft) · Docker Compose
