"""
app.py

Aplicacao web que:
  1. Roda o CanalWatcher em background, conectado ao Canal Server.
  2. Mantem um historico curto (em memoria) dos ultimos eventos.
  3. Transmite cada evento novo para todos os clientes conectados via
     WebSocket, em tempo real.
  4. Serve o frontend estatico (static/index.html).
"""

import asyncio
import json
import logging
import threading
from collections import deque
from contextlib import asynccontextmanager
from typing import List

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from canal_client import CanalConfig, CanalWatcher

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("app")

HISTORY_MAX_SIZE = 200
event_history: deque = deque(maxlen=HISTORY_MAX_SIZE)


class ConnectionManager:
    def __init__(self):
        self.active: List[WebSocket] = []
        self._lock = threading.Lock()

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        with self._lock:
            self.active.append(websocket)

    def disconnect(self, websocket: WebSocket):
        with self._lock:
            if websocket in self.active:
                self.active.remove(websocket)

    async def broadcast(self, message: dict):
        payload = json.dumps(message, ensure_ascii=False)
        with self._lock:
            targets = list(self.active)
        for ws in targets:
            try:
                await ws.send_text(payload)
            except Exception:
                self.disconnect(ws)


manager = ConnectionManager()
watcher: CanalWatcher | None = None
watcher_thread: threading.Thread | None = None


def _make_event_callback(loop: asyncio.AbstractEventLoop):
    """
    Cria o callback chamado pela thread do CanalWatcher (sincrona) para
    cada evento novo. Ele agenda o broadcast assincrono na loop principal
    do FastAPI de forma thread-safe.
    """

    def on_event(event: dict):
        event_history.append(event)
        asyncio.run_coroutine_threadsafe(manager.broadcast(event), loop)

    return on_event


@asynccontextmanager
async def lifespan(app: FastAPI):
    global watcher, watcher_thread

    loop = asyncio.get_event_loop()
    config = CanalConfig()
    watcher = CanalWatcher(config, on_event=_make_event_callback(loop))
    watcher_thread = threading.Thread(target=watcher.run_forever, daemon=True)
    watcher_thread.start()
    logger.info("CanalWatcher iniciado em background (%s:%s, destination=%s)",
                config.host, config.port, config.destination.decode())

    yield

    if watcher:
        watcher.stop()


app = FastAPI(title="Canal Watch", lifespan=lifespan)


@app.get("/api/events")
async def get_events():
    """Retorna o historico recente, usado para popular a tela ao carregar."""
    return list(event_history)


@app.get("/api/health")
async def health():
    return {"status": "ok"}


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            # Nao esperamos mensagens do cliente, mas precisamos manter
            # a conexao viva e detectar desconexao.
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)


app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/")
async def index():
    return FileResponse("static/index.html")
