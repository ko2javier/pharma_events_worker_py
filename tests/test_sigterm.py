# tests/test_sigterm.py — `docker stop` manda SIGTERM: el worker debe parar
# por la misma vía que Ctrl+C (cancelando su tarea), para que el finally de
# main() cierre el consumidor y el grupo se despida limpiamente.

import asyncio
import os
import signal
import sys

import pytest

from app.worker import parar_con_sigterm


@pytest.mark.skipif(sys.platform == "win32", reason="Windows no tiene add_signal_handler")
async def test_sigterm_cancela_la_tarea_y_corre_el_finally():
    cerrado = False

    async def tarea_falsa():
        nonlocal cerrado
        parar_con_sigterm()
        try:
            await asyncio.sleep(30)   # el bucle del consumidor
        finally:
            cerrado = True            # aquí main() hace consumer.stop()

    tarea = asyncio.create_task(tarea_falsa())
    await asyncio.sleep(0.1)          # que llegue a dormir con el handler puesto
    os.kill(os.getpid(), signal.SIGTERM)

    with pytest.raises(asyncio.CancelledError):
        await tarea
    assert cerrado
