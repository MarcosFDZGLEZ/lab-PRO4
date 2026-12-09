"""Productor del laboratorio: envía lecturas de temperatura de camiones a Kafka.

Uso (desde la carpeta del repositorio):
    docker compose run --rm tools python productor.py normal
    docker compose run --rm tools python productor.py invalida [--sin-validar]
    docker compose run --rm tools python productor.py tardia-aceptada
    docker compose run --rm tools python productor.py tardia-excesiva
    docker compose run --rm tools python productor.py libre --temperatura 9 --segundo 30

Las fechas NO son la hora actual: se fijan en un "minuto base" (10 minutos en el pasado)
que se guarda en .estado_lab.json. Así el resultado es reproducible y no depende de
pulsar un botón en el segundo exacto.
"""
import argparse
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Producer
from jsonschema import Draft202012Validator

from comun import (KAFKA_BOOTSTRAP, TOPIC_LECTURAS, a_json, descargar_esquema,
                   hora, iso_z)

CAMION = "CAM-012"
VENTANA = timedelta(minutes=1)
GRACIA = timedelta(seconds=30)
ESTADO = Path(__file__).with_name(".estado_lab.json")

# ---------------------------------------------------------------------------
# EJERCICIO (paso 3): esta lectura incumple el contrato registrado en Apicurio.
# Ejecuta `productor.py invalida`, lee el error y corrige el valor.
TEMPERATURA_INVALIDA = "mucho calor"
# ---------------------------------------------------------------------------


# ---------- minuto base (reproducible) ----------

def _leer_base():
    if ESTADO.exists():
        return datetime.fromisoformat(json.loads(ESTADO.read_text())["base"])
    return None


def nueva_base(ahora=None) -> datetime:
    """Minuto base nuevo. Siempre posterior al anterior, porque el tiempo del flujo nunca retrocede."""
    ahora = (ahora or datetime.now(timezone.utc)).replace(second=0, microsecond=0)
    base = ahora - timedelta(minutes=10)
    previa = _leer_base()
    if previa is not None and base < previa + timedelta(minutes=5):
        base = previa + timedelta(minutes=5)
    ESTADO.write_text(json.dumps({"base": base.isoformat()}))
    return base


def base_actual() -> datetime:
    base = _leer_base()
    if base is None:
        sys.exit("No hay minuto base. Ejecuta primero:  productor.py normal")
    return base


def lectura(camion: str, temperatura, base: datetime, segundo: int) -> dict:
    return {"camion_id": camion, "temperatura": temperatura,
            "fecha_hora": iso_z(base + timedelta(seconds=segundo))}


# ---------- envío ----------

class Enviador:
    def __init__(self, validar=True):
        self.producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
        self.validador = Draft202012Validator(descargar_esquema()) if validar else None
        if not validar:
            print("!! Validación DESACTIVADA: se envía sin comprobar el contrato")

    def enviar(self, valor: dict, nota: str = "") -> bool:
        if self.validador is not None:
            errores = list(self.validador.iter_errors(valor))
            if errores:
                print(f"✗ RECHAZADA por el contrato (no se envía): {valor}")
                for e in errores:
                    campo = ".".join(str(p) for p in e.path) or "(mensaje)"
                    print(f"    - {campo}: {e.message}")
                return False
        # Clave = camión: todas sus lecturas van a la misma partición y en orden.
        # OJO: no ponemos timestamp al registro. Kafka le pone la hora de llegada;
        # la app de Streams usa fecha_hora gracias a su TimestampExtractor.
        self.producer.produce(TOPIC_LECTURAS, key=valor["camion_id"].encode(), value=a_json(valor))
        self.producer.flush(10)
        print(f"→ enviada  {valor['camion_id']}  {str(valor['temperatura']):>5} °C  "
              f"fecha_hora={hora(valor['fecha_hora'])}  {nota}")
        return True


# ---------- escenarios ----------

def normal(_args):
    base = nueva_base()
    print(f"Minuto base: {hora(iso_z(base))}  (ventana {hora(iso_z(base))}–{hora(iso_z(base + VENTANA))})")
    e = Enviador()
    for segundo, temp in ((10, 8.0), (25, 10.0), (40, 12.0)):
        e.enviar(lectura(CAMION, temp, base, segundo))
    print("Esperado en el consumidor de medias: 8.0 → 9.0 → 10.0")


def invalida(args):
    base = base_actual()
    # Otro camión para no alterar la media de CAM-012.
    ok = Enviador(validar=not args.sin_validar).enviar(
        lectura("CAM-099", TEMPERATURA_INVALIDA, base, 5))
    if ok and args.sin_validar:
        print("Mira los logs de la app de Streams: ¿qué hace con este mensaje?")


def tardia_aceptada(_args):
    base = base_actual()
    e = Enviador()
    print(f"La ventana {hora(iso_z(base))}–{hora(iso_z(base + VENTANA))} se cierra en "
          f"{hora(iso_z(base + VENTANA + GRACIA))} (fin + {int(GRACIA.total_seconds())} s de gracia)")
    e.enviar(lectura(CAMION, 7.0, base, 70), "(minuto siguiente: el tiempo del flujo avanza a +70 s)")
    e.enviar(lectura(CAMION, 6.0, base, 50), "(RETRASADA: pertenece al primer minuto)")
    print("Esperado: la media del primer minuto pasa de 10.0 a 9.0 → (8+10+12+6)/4")


def tardia_excesiva(_args):
    base = base_actual()
    e = Enviador()
    e.enviar(lectura(CAMION, 7.0, base, 100), "(el tiempo del flujo avanza a +100 s: pasa el cierre en +90 s)")
    e.enviar(lectura(CAMION, 30.0, base, 55), "(DEMASIADO TARDE para el primer minuto)")
    print("Esperado: la media del primer minuto NO cambia. Mira los logs de la app de Streams.")


def libre(args):
    base = base_actual()
    Enviador().enviar(lectura(args.camion, args.temperatura, base, args.segundo),
                      f"(segundo {args.segundo} desde el minuto base)")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="escenario", required=True)
    sub.add_parser("normal", help="3 lecturas del mismo camión y minuto (8, 10, 12 °C)").set_defaults(f=normal)
    pi = sub.add_parser("invalida", help="lectura que incumple el esquema")
    pi.add_argument("--sin-validar", action="store_true", help="enviarla sin comprobar el contrato")
    pi.set_defaults(f=invalida)
    sub.add_parser("tardia-aceptada", help="lectura retrasada dentro del periodo de gracia").set_defaults(f=tardia_aceptada)
    sub.add_parser("tardia-excesiva", help="lectura retrasada fuera del periodo de gracia").set_defaults(f=tardia_excesiva)
    pl = sub.add_parser("libre", help="una lectura a medida")
    pl.add_argument("--temperatura", type=float, required=True)
    pl.add_argument("--segundo", type=int, required=True, help="segundos desde el minuto base")
    pl.add_argument("--camion", default=CAMION)
    pl.set_defaults(f=libre)
    args = p.parse_args()
    args.f(args)


if __name__ == "__main__":
    main()
