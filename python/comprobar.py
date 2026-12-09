"""Comprobación de la preparación (ejecutar en casa, antes de la clase).

    docker compose up -d --build
    docker compose run --rm tools python comprobar.py
    docker compose down -v

Recorre todo el camino: Apicurio -> productor -> Kafka -> Kafka Streams -> topic de medias.
"""
import json
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient
from jsonschema import Draft202012Validator

from comun import (KAFKA_BOOTSTRAP, TOPIC_LECTURAS, TOPIC_MEDIAS, a_json,
                   descargar_esquema, iso_z)

TIEMPO_MAXIMO = 90  # s; la app de Streams puede tardar en arrancar la primera vez


def fallo(texto):
    sys.exit(f"\n✗ FALLO: {texto}\n  Consulta la sección 'Problemas frecuentes' del README.")


def main():
    print("1/4 Kafka y topics...", end=" ", flush=True)
    try:
        topics = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP}).list_topics(timeout=10).topics
    except Exception as e:  # noqa: BLE001
        fallo(f"no se puede conectar con Kafka ({e}). ¿Has hecho 'docker compose up -d'?")
    if TOPIC_LECTURAS not in topics or TOPIC_MEDIAS not in topics:
        fallo("faltan los topics. Mira 'docker compose logs init'.")
    print("OK")

    print("2/4 Esquema en Apicurio...", end=" ", flush=True)
    try:
        validador = Draft202012Validator(descargar_esquema())
    except Exception as e:  # noqa: BLE001
        fallo(f"no se puede descargar el esquema de Apicurio ({e}).")
    print("OK")

    # Hora muy en el pasado para no adelantar el tiempo del flujo del laboratorio.
    momento = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(minutes=60)
    valor = {"camion_id": "CAM-000", "temperatura": 4.0, "fecha_hora": iso_z(momento + timedelta(seconds=15))}
    print("3/4 Enviar lectura válida...", end=" ", flush=True)
    if list(validador.iter_errors(valor)):
        fallo("la lectura de prueba no cumple el esquema (¿has modificado el esquema?)")
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
    producer.produce(TOPIC_LECTURAS, key=b"CAM-000", value=a_json(valor))
    if producer.flush(10) != 0:
        fallo("no se pudo enviar el mensaje a Kafka")
    print("OK")

    print("4/4 Esperar la media calculada por Kafka Streams...", end=" ", flush=True)
    consumer = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": f"check-{uuid.uuid4()}",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe([TOPIC_MEDIAS])
    limite = time.time() + TIEMPO_MAXIMO
    try:
        while time.time() < limite:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            m = json.loads(msg.value())
            if m.get("camion_id") == "CAM-000" and m.get("ventana_inicio") == iso_z(momento):
                print("OK")
                print("\n✓ TODO CORRECTO. Ya puedes apagar con:  docker compose down -v")
                return
    finally:
        consumer.close()
    fallo("no ha llegado la media. Mira 'docker compose logs streams'. "
          "Si ya habías usado el laboratorio sin 'down -v', reinícialo y repite.")


if __name__ == "__main__":
    main()
