#!/usr/bin/env python3
"""
Script para conectar em um Canal Server (Alibaba) e imprimir em tempo real
as mudancas de binlog detectadas para a tabela `item` do banco `demo`.

Requisitos:
    pip install canal-python

    Ou, se o pacote do PyPI estiver desatualizado/nao funcionar com seu Python,
    instale direto do GitHub:
        pip install git+https://github.com/alibaba/canal.git#subdirectory=client-side/python

    Se nenhum dos dois funcionar, copie a pasta `canal/` do projeto
    bithaolee/canal-python (https://github.com/bithaolee/canal-python)
    para o mesmo diretorio deste script.

Como funciona:
    O Canal Server nao fala um protocolo de texto simples na porta 11111,
    ele usa um protocolo binario baseado em Protobuf (handshake -> auth ->
    subscribe -> get/ack). A lib `canal-python` implementa esse protocolo
    pra gente, entao o script abaixo so usa o client dela.

IMPORTANTE:
    - `destination` precisa ser o NOME do destination configurado no Canal
      Server (a pasta dentro de conf/, ex: "example"), NAO o nome do banco
      de dados MySQL. Se voce criou a instancia com outro nome, ajuste
      abaixo.
    - `filter` e uma regex no formato "schema.table". Como voce querso a
      tabela `item` do banco `demo`, o filtro fica "demo\\.item".
"""

import time
import sys
from datetime import datetime

try:
    from canal.client import Client
    from canal.protocol import EntryProtocol_pb2
except ImportError:
    print("Erro: pacote 'canal-python' nao encontrado.")
    print("Instale com: pip install canal-python")
    sys.exit(1)


# ---------- CONFIGURACAO ----------
CANAL_HOST = "64.176.192.102"       # IP/host onde o Canal Server esta rodando
CANAL_PORT = 11111              # porta do canal (canal.port no canal.properties)
CANAL_USERNAME = b""            # usuario, se auth estiver habilitada
CANAL_PASSWORD = b""            # senha, se auth estiver habilitada
CLIENT_ID = b"1001"             # id do cliente (pode ser qualquer numero unico)
DESTINATION = b"example"        # nome do destination configurado no canal (NAO o nome do banco!)
FILTER = b"demo\\.item"         # regex schema.tabela -> so a tabela item do banco demo
BATCH_SIZE = 100                # quantidade de eventos por "get"
POLL_INTERVAL_SEC = 1           # intervalo entre polls quando nao ha eventos novos
# -----------------------------------


def format_column(column):
    """Formata uma coluna do row change para exibicao."""
    return f"{column.name}={column.value!r}"


def format_event_time(header):
    """
    Formata a data/hora REAL do evento, tirada do header do binlog
    (header.executeTime, em milissegundos desde epoch). Essa e a hora
    em que a mudanca de fato ocorreu no MySQL, independente do que
    esteja (ou nao) gravado numa coluna tipo `update_time` da tabela.
    """
    execute_time_ms = header.executeTime
    dt = datetime.fromtimestamp(execute_time_ms / 1000.0)
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def handle_row_change(header, row_change):
    db = header.schemaName
    table = header.tableName
    event_type = header.eventType  # INSERT, UPDATE, DELETE
    event_time = format_event_time(header)

    for row in row_change.rowDatas:
        if event_type == EntryProtocol_pb2.EventType.DELETE:
            cols = ", ".join(format_column(c) for c in row.beforeColumns)
            print(f"[DELETE] {db}.{table} | data/hora: {event_time}")
            print(f"    dados: {cols}")

        elif event_type == EntryProtocol_pb2.EventType.INSERT:
            cols = ", ".join(format_column(c) for c in row.afterColumns)
            print(f"[INSERT] {db}.{table} | data/hora: {event_time}")
            print(f"    dados: {cols}")

        else:  # UPDATE
            before = ", ".join(format_column(c) for c in row.beforeColumns)
            after = ", ".join(format_column(c) for c in row.afterColumns)
            print(f"[UPDATE] {db}.{table} | data/hora: {event_time}")
            print(f"    antes : {before}")
            print(f"    depois: {after}")


def main():
    client = Client()

    print(f"Conectando em {CANAL_HOST}:{CANAL_PORT} ...")
    client.connect(host=CANAL_HOST, port=CANAL_PORT)
    client.check_valid(username=CANAL_USERNAME, password=CANAL_PASSWORD)
    client.subscribe(client_id=CLIENT_ID, destination=DESTINATION, filter=FILTER)

    print(f"Inscrito no destination='{DESTINATION.decode()}' "
          f"com filtro='{FILTER.decode()}'. Aguardando mudancas... (Ctrl+C para sair)\n")

    try:
        while True:
            message = client.get(BATCH_SIZE)
            entries = message["entries"]

            if not entries:
                time.sleep(POLL_INTERVAL_SEC)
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

                header = entry.header
                handle_row_change(header, row_change)

    except KeyboardInterrupt:
        print("\nEncerrando...")
    finally:
        client.disconnect()


if __name__ == "__main__":
    main()
