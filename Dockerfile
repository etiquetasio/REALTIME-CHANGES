FROM python:3.11-slim

WORKDIR /app

# Instala dependencias primeiro (aproveita cache de camada do Docker)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copia o restante do codigo
COPY . .

# Porta em que o servidor web (painel) vai escutar
ENV PORT=3000
EXPOSE 3000

# Usa $PORT se a Railway sobrescrever, senao cai no default 3000
CMD ["sh", "-c", "uvicorn app:app --host 0.0.0.0 --port ${PORT:-3000}"]
