"""
canal_client.py

Encapsula a conexao com o Canal Server (Alibaba) e traduz os eventos de
binlog capturados em dicionarios simples, prontos para serem enviados
via WebSocket para o frontend.

Roda em uma thread dedicada porque o cliente `canal-python` e sincrono
(bloqueante), enquanto o resto da aplicacao (FastAPI) e assincrono.
"""

import os

# Precisa ser definido ANTES de importar qualquer coisa de `canal` ou
# `google.protobuf`, pois os arquivos *_pb2.py desse pacote foram gerados
# com uma versao antiga do protobuf e nao sao compativeis com a
# implementacao C/upb usada por padrao em versoes recentes da lib.
os.environ.setdefault("PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION", "python")

import logging
import threading
import time
from datetime import datetime
from typing import Callable, Optional

from canal.client import Client
from canal.protocol import EntryProtocol_pb2

logger = logging.getLogger("canal_client")


class CanalConfig:
    """Configuracao de conexao, lida a partir de variaveis de ambiente."""

    def __init__(self):
        self.host = os.environ.get("CANAL_HOST", "64.176.192.102")
        self.port = int(os.environ.get("CANAL_PORT", "11111"))
        self.username = os.environ.get("CANAL_USERNAME", "").encode()
        self.password = os.environ.get("CANAL_PASSWORD", "").encode()
        self.client_id = os.environ.get("CANAL_CLIENT_ID", "1001").encode()
        self.destination = os.environ.get("CANAL_DESTINATION", "example").encode()
        self.filter = os.environ.get("CANAL_FILTER", "demo\\.item").encode()
        self.batch_size = int(os.environ.get("CANAL_BATCH_SIZE", "100"))
        self.poll_interval_sec = float(os.environ.get("CANAL_POLL_INTERVAL", "1"))
        self.reconnect_delay_sec = float(os.environ.get("CANAL_RECONNECT_DELAY", "5"))


def _format_columns(columns) -> dict:
    return {c.name: c.value for c in columns}


def _diff_changed_fields(before: dict, after: dict) -> list:
    """Retorna a lista de nomes de campos cujo valor mudou."""
    changed = []
    for key in after:
        if before.get(key) != after.get(key):
            changed.append(key)
    return changed


def _row_change_to_events(header, row_change) -> list:
    """Converte um RowChange do protobuf em uma lista de dicts serializaveis."""
    db = header.schemaName
    table = header.tableName
    event_type = header.eventType  # INSERT, UPDATE, DELETE
    execute_time_ms = header.executeTime
    event_time_iso = datetime.fromtimestamp(execute_time_ms / 1000.0).isoformat()

    events = []
    for row in row_change.rowDatas:
        if event_type == EntryProtocol_pb2.EventType.DELETE:
            before = _format_columns(row.beforeColumns)
            events.append({
                "type": "DELETE",
                "db": db,
                "table": table,
                "event_time": event_time_iso,
                "before": before,
                "after": None,
                "changed_fields": [],
            })

        elif event_type == EntryProtocol_pb2.EventType.INSERT:
            after = _format_columns(row.afterColumns)
            events.append({
                "type": "INSERT",
                "db": db,
                "table": table,
                "event_time": event_time_iso,
                "before": None,
                "after": after,
                "changed_fields": list(after.keys()),
            })

        else:  # UPDATE
            before = _format_columns(row.beforeColumns)
            after = _format_columns(row.afterColumns)
            events.append({
                "type": "UPDATE",
                "db": db,
                "table": table,
                "event_time": event_time_iso,
                "before": before,
                "after": after,
                "changed_fields": _diff_changed_fields(before, after),
            })

    return events


class CanalWatcher:
    """
    Conecta no Canal Server e chama `on_event(event_dict)` para cada
    mudanca de linha detectada. Projetado para rodar em loop continuo
    numa thread separada (veja `run_forever`), com reconexao automatica
    caso a conexao caia.
    """

    def __init__(self, config: CanalConfig, on_event: Callable[[dict], None]):
        self.config = config
        self.on_event = on_event
        self._stop_event = threading.Event()

    def stop(self):
        self._stop_event.set()

    def run_forever(self):
        """Loop principal: conecta, consome, reconecta em caso de erro."""
        cfg = self.config
        while not self._stop_event.is_set():
            client = Client()
            try:
                logger.info("Conectando em %s:%s ...", cfg.host, cfg.port)
                client.connect(host=cfg.host, port=cfg.port)
                client.check_valid(username=cfg.username, password=cfg.password)
                client.subscribe(
                    client_id=cfg.client_id,
                    destination=cfg.destination,
                    filter=cfg.filter,
                )
                logger.info(
                    "Inscrito no destination=%s filtro=%s",
                    cfg.destination.decode(), cfg.filter.decode(),
                )

                self._consume_loop(client)

            except Exception:
                logger.exception("Erro na conexao com o Canal Server. Reconectando em %ss...",
                                  cfg.reconnect_delay_sec)
            finally:
                try:
                    client.disconnect()
                except Exception:
                    pass

            if not self._stop_event.is_set():
                time.sleep(cfg.reconnect_delay_sec)

    def _consume_loop(self, client: Client):
        cfg = self.config
        while not self._stop_event.is_set():
            message = client.get(cfg.batch_size)
            entries = message["entries"]

            if not entries:
                time.sleep(cfg.poll_interval_sec)
                continue

            for entry in entries:
                entry_type = entry.entryType
                if entry_type in (
                    EntryProtocol_pb2.EntryType.TRANSACTIONBEGIN,
                    EntryProtocol_pb2.EntryType.TRANSACTIONEND,
                ):
                    continue

                row_change = EntryProtocol_pb2.RowChange()
                row_change.MergeFromString(entry.storeValue)

                for event in _row_change_to_events(entry.header, row_change):
                    self.on_event(event)
