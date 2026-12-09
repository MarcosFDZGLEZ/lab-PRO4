"""Prepara el entorno: crea los topics y registra el esquema en Apicurio.

Lo ejecuta el servicio `init` de docker compose en cada arranque. Es idempotente.
"""
import json
import sys
import time
from pathlib import Path

import requests
from confluent_kafka.admin import AdminClient, NewTopic

from comun import (APICURIO_URL, GRUPO_ESQUEMA, ID_ESQUEMA, KAFKA_BOOTSTRAP,
                   TOPIC_LECTURAS, TOPIC_MEDIAS, VERSION_ESQUEMA)

RUTA_ESQUEMA = Path("/esquemas/lectura-temperatura.schema.json")


def esperar(descripcion, comprobacion, intentos=60, pausa=2):
    for _ in range(intentos):
        try:
            if comprobacion():
                print(f"[init] {descripcion}: OK")
                return
        except Exception:  # noqa: BLE001 - aún arrancando
            pass
        time.sleep(pausa)
    sys.exit(f"[init] ERROR: {descripcion} no responde")


def crear_topics():
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    esperar("Kafka", lambda: admin.list_topics(timeout=5) is not None)

    existentes = set(admin.list_topics(timeout=10).topics)
    # 1 partición a propósito: el "tiempo del flujo" de Kafka Streams avanza por partición.
    nuevos = [NewTopic(t, num_partitions=1, replication_factor=1)
              for t in (TOPIC_LECTURAS, TOPIC_MEDIAS) if t not in existentes]
    for topic, futuro in admin.create_topics(nuevos).items():
        futuro.result()
        print(f"[init] topic creado: {topic}")
    if not nuevos:
        print("[init] topics ya existían")


def registrar_esquema():
    esperar("Apicurio", lambda: requests.get(
        f"{APICURIO_URL}/apis/registry/v3/system/info", timeout=3).ok)

    esquema = json.loads(RUTA_ESQUEMA.read_text(encoding="utf-8"))
    cuerpo = {
        "artifactId": ID_ESQUEMA,
        "artifactType": "JSON",
        "firstVersion": {
            "version": VERSION_ESQUEMA,
            "content": {"content": json.dumps(esquema), "contentType": "application/json"},
        },
    }
    r = requests.post(f"{APICURIO_URL}/apis/registry/v3/groups/{GRUPO_ESQUEMA}/artifacts",
                      json=cuerpo, timeout=10)
    if r.status_code == 409:
        print("[init] esquema ya registrado")
    elif r.ok:
        print(f"[init] esquema registrado: {GRUPO_ESQUEMA}/{ID_ESQUEMA} v{VERSION_ESQUEMA}")
    else:
        sys.exit(f"[init] ERROR registrando esquema: {r.status_code} {r.text}")


if __name__ == "__main__":
    crear_topics()
    registrar_esquema()
    print("[init] entorno listo")
