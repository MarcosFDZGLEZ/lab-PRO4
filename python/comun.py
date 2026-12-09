"""Utilidades compartidas por los scripts del laboratorio."""
import json
import os
from datetime import datetime, timezone

import requests

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
APICURIO_URL = os.getenv("APICURIO_URL", "http://localhost:8085")
TOPIC_LECTURAS = os.getenv("TOPIC_LECTURAS", "lecturas-temperatura")
TOPIC_MEDIAS = os.getenv("TOPIC_MEDIAS", "medias-temperatura")

GRUPO_ESQUEMA = "default"
ID_ESQUEMA = "lectura-temperatura"
VERSION_ESQUEMA = os.getenv("VERSION_ESQUEMA", "1")


def url_esquema(version: str = VERSION_ESQUEMA) -> str:
    return (f"{APICURIO_URL}/apis/registry/v3/groups/{GRUPO_ESQUEMA}"
            f"/artifacts/{ID_ESQUEMA}/versions/{version}/content")


def descargar_esquema() -> dict:
    """Pide a Apicurio el contrato. Apicurio solo lo guarda y lo sirve: quien valida es el cliente."""
    respuesta = requests.get(url_esquema(), timeout=5)
    respuesta.raise_for_status()
    return respuesta.json()


def iso_z(momento: datetime) -> str:
    """2026-12-08T10:00:10Z (formato exigido por el esquema)."""
    return momento.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def hora(momento_iso: str) -> str:
    """'2026-12-08T10:00:10Z' -> '10:00:10'."""
    return momento_iso[11:19]


def a_json(valor: dict) -> bytes:
    return json.dumps(valor, ensure_ascii=False).encode("utf-8")
