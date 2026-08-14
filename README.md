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

1. Suba este repositorio para o GitHub.
2. Na Railway, crie um novo projeto a partir do repositorio (**New
   Project → Deploy from GitHub repo**).
3. A Railway detecta o `requirements.txt` + `Procfile`/`railway.json`
   automaticamente (builder Nixpacks) e roda
   `uvicorn app:app --host 0.0.0.0 --port $PORT`.
4. Em **Variables**, configure as mesmas variaveis do `.env.example`
   (principalmente `CANAL_HOST`, `CANAL_PORT` e `CANAL_DESTINATION`)
   apontando para o IP publico do seu canal-server.
5. Garanta que a porta do canal-server (11111) esteja acessivel a
   partir da internet (ou pelo menos a partir da rede da Railway) —
   verifique firewall/security group do host onde o canal roda.
6. Depois do deploy, a Railway gera uma URL publica
   (`https://seu-app.up.railway.app`) servindo o painel.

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
