# app/config.py — el application.yml del worker
#
# Mismo patrón que pharma_back_py/app/core/config.py: pydantic-settings lee
# las variables de entorno (o el .env) y las valida al arrancar. Los valores
# por defecto son los del docker-compose LOCAL; en el VPS vendrán del .env.

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    kafka_bootstrap: str = "localhost:9092"
    kafka_topic: str = "pharma.events"
    # El groupId de @KafkaListener. Con este nombre Kafka guarda el marcapáginas
    # del worker; si lo cambias, el worker empieza "de cero" como un grupo nuevo.
    kafka_group_id: str = "pharma-events-worker"

    database_url: str = "postgresql+asyncpg://worker:worker@localhost:5433/pharma_events"

    # Fallos PASAJEROS (Postgres caído): se reintenta el mismo evento esperando
    # 1, 2, 4, 8... segundos, sin pasar nunca de este techo. No hay límite de
    # intentos: saltarlo sería perder la venta (idea 4 de la fase 0).
    reintento_espera_max_s: float = 30.0


@lru_cache
def get_settings() -> Settings:
    return Settings()
