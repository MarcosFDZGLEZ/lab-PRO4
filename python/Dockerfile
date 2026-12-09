FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

# El código se monta como volumen (./python:/app) para que los cambios se vean sin reconstruir.
COPY . .
