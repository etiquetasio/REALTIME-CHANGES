# ESL Watch

Painel web em tempo real que mostra as mudancas capturadas pelo Canal
Server (Alibaba) na tabela `item` do banco `demo` — pensado para o
contexto de etiquetas eletronicas de prateleira (ESL).

- **Backend**: FastAPI. Mantem uma conexao persistente com o Canal
  Server em background (thread separada, com reconexao automatica) e
  transmite cada evento novo para o navegador via WebSocket.
- **Frontend**: uma pagina estatica (`static/index.html`) que se conecta
  no WebSocket e mostra o feed de mudancas, com destaque (diff) dos
  campos alterados. Ja tem um espaco reservado para a imagem de preview
  da etiqueta (a ser conectado numa proxima etapa).

## Rodando localmente

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt

cp .env.example .env
# edite o .env com o host/porta reais do seu canal-server

# carregue as variaveis do .env (ou exporte manualmente) e rode:
uvicorn app:app --reload --port 8000
```

Abra `http://localhost:8000` no navegador.

> No Windows, se aparecer o erro `TypeError: Descriptors cannot be
> created directly` ou `ModuleNotFoundError: No module named 'google'`,
> veja a secao [Notas sobre o protobuf](#notas-sobre-o-protobuf) abaixo
> — o `canal_client.py` ja tenta contornar isso automaticamente, mas a
> causa raiz e explicada la.

## Variaveis de ambiente

Veja `.env.example` para a lista completa. As mais importantes:

| Variavel            | Descricao                                                            |
|---------------------|------------------------------------------------------------------------|
| `CANAL_HOST`         | Host/IP onde o canal-server esta rodando                              |
| `CANAL_PORT`         | Porta do canal (padrao 11111)                                         |
| `CANAL_DESTINATION`  | Nome da instancia configurada no canal (pasta em `conf/`, ex: `example`) |
| `CANAL_FILTER`       | Regex `schema\.tabela` a observar                                     |
| `CANAL_USERNAME` / `CANAL_PASSWORD` | Credenciais, se autenticacao estiver habilitada no canal.properties |

## Deploy na Railway

Este projeto usa um `Dockerfile` explicito (builder `DOCKERFILE`,
configurado em `railway.json`) em vez de deixar a Railway adivinhar o
stack — evita builds que "funcionam" mas esquecem de instalar as
dependencias.

1. **Garanta que os arquivos estao na RAIZ do repositorio no GitHub**
   (`app.py`, `Dockerfile`, `requirements.txt` etc. direto na raiz, sem
   uma pasta `canal-watch-app/` por dentro do repo). Esse e o erro mais
   comum de "ModuleNotFoundError" no deploy: o repositorio acaba com
   uma pasta aninhada e a Railway nao acha os arquivos onde espera.
2. Na Railway, **New Project → Deploy from GitHub repo**, selecione o
   repositorio.
3. Confirme que a Railway detectou o builder **Dockerfile** (aparece em
   Settings → Build). Se não detectar automaticamente, force em
   Settings → Build → Builder = `Dockerfile`.
4. Em **Variables**, configure:
   - `CANAL_HOST=64.176.192.102`
   - `CANAL_PORT=11111`
   - `CANAL_DESTINATION=example`
   - `CANAL_FILTER=demo\.item`
   - (demais variaveis do `.env.example`, se precisar mudar o padrao)
5. Em **Settings → Networking**, gere um dominio publico e confirme que
   a porta exposta e a **3000** (e a porta que o `Dockerfile` expoe e
   onde o Uvicorn escuta).
6. Garanta que a porta **11111 do canal-server** (`64.176.192.102`)
   esteja acessivel a partir da internet — verifique firewall/security
   group do host onde o canal roda. Sem isso, o app builda e sobe, mas
   fica preso em loop de reconexao (voce vera isso nos Deploy Logs como
   `Erro na conexao com o Canal Server. Reconectando em 5s...`).
7. Depois do deploy, a Railway gera uma URL publica
   (`https://seu-app.up.railway.app`) servindo o painel na porta 3000
   internamente.

## Notas sobre o protobuf

O pacote `canal-python` (cliente do Canal) foi publicado em 2019 e seus
arquivos `_pb2.py` (gerados pelo `protoc`) sao incompatíveis com a
implementacao C/upb usada por padrao a partir do `protobuf` 4.x. Duas
medidas cobrem isso neste projeto:

1. `requirements.txt` fixa `protobuf==3.20.3` (a ultima versao 3.x,
   ainda compativel com os `_pb2.py` antigos).
2. `canal_client.py` define
   `PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION=python` antes de importar
   qualquer coisa do pacote `canal`, forcando a implementacao Python
   pura do protobuf (mais lenta, mas irrelevante no volume de eventos
   desse caso de uso).

## Proximos passos

- Conectar a imagem real de preview da etiqueta no card de cada evento
  (hoje e so um placeholder).
- Persistir o historico de eventos em um banco/arquivo, em vez de
  manter so os ultimos 200 em memoria (que se perdem a cada restart do
  processo).
