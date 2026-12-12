# Dockerfile — la imagen del worker (la construye el workflow y la publica en ghcr.io)
# Python como en CI (3.14), con la etiqueta EXACTA para que dos builds den lo mismo.
FROM python:3.14.10-slim-trixie

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /srv

# Primero las dependencias: la capa se reutiliza mientras requirements.txt no cambie
COPY requirements.txt .
RUN pip install -r requirements.txt

# Sólo lo que corre: ni tests, ni scripts, ni schema (la base se prepara a mano)
COPY app/ app/

# Sin root: si alguien rompiera el worker, no es root dentro del contenedor
RUN useradd --system --no-create-home worker
USER worker

CMD ["python", "-m", "app.worker"]
