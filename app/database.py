# app/database.py — el DataSource y la fábrica de sesiones
#
# Igual que pharma_back_py/app/core/database.py, pero sin get_db(): aquí no hay
# peticiones HTTP a las que inyectar una sesión. El worker abre una por evento.

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.config import get_settings

engine = create_async_engine(
    get_settings().database_url,
    pool_size=2,          # el worker procesa de uno en uno: 1 para el evento + 1 para la DLQ
    max_overflow=0,
    pool_pre_ping=True,   # si Postgres se reinició, la conexión muerta se detecta aquí y no a mitad de evento
)

# expire_on_commit=False: lo mismo que en pharma. Tras el commit los objetos no
# se "caducan", así que leer un atributo no dispara otra consulta.
Session = async_sessionmaker(engine, expire_on_commit=False)
