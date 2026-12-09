"""Consumidor del laboratorio.

    docker compose run --rm tools python consumidor.py medias     # resultados de Kafka Streams
    docker compose run --rm tools python consumidor.py lecturas   # mensajes en bruto del productor

Ctrl+C para salir.
"""
import argparse
import json
import uuid
from datetime import datetime, timezone

from confluent_kafka import Consumer

from comun import KAFKA_BOOTSTRAP, TOPIC_LECTURAS, TOPIC_MEDIAS, hora


def hora_kafka(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%H:%M:%S")


def mostrar_lectura(msg):
    clave = msg.key().decode() if msg.key() else None
    _, ts = msg.timestamp()
    print(f"partición={msg.partition()} offset={msg.offset():<3} clave={clave}  "
          f"timestamp_kafka={hora_kafka(ts)}  valor={msg.value().decode()}")


def mostrar_media(msg):
    m = json.loads(msg.value())
    print(f"{m['camion_id']}  ventana {hora(m['ventana_inicio'])}–{hora(m['ventana_fin'])}  "
          f"media {m['media']:6.2f} °C  ({m['lecturas']} lecturas)")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("que", choices=["medias", "lecturas"])
    p.add_argument("--desde-ahora", action="store_true", help="ignorar los mensajes anteriores")
    args = p.parse_args()

    topic, mostrar = {"medias": (TOPIC_MEDIAS, mostrar_media),
                      "lecturas": (TOPIC_LECTURAS, mostrar_lectura)}[args.que]
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": f"consola-{uuid.uuid4()}",   # grupo nuevo: cada consola lo ve todo
        "auto.offset.reset": "latest" if args.desde_ahora else "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([topic])
    print(f"Escuchando {topic}... (Ctrl+C para salir)")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"error: {msg.error()}")
                continue
            mostrar(msg)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
