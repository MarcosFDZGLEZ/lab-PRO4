# Estado del proyecto: laboratorio Kafka Streams (Pulso 1.1)

_Actualizado el 9 de diciembre de 2026._

Este documento resume **qué se ha hecho**, **qué se ha probado** y **qué falta** antes de mandar el laboratorio a los compañeros. Para usar el laboratorio, leed el `README.md`. Para dar la clase, leed `GUIA_PONENTES.md`.

---

## 1. Qué es

Es una práctica de 25 minutos para la sesión de Kafka Streams. Un productor en Python envía lecturas de temperatura de un camión. Una app de Kafka Streams en Java calcula la **media por camión y minuto**. Con ella se enseñan cuatro cosas:

- la clave y las particiones,
- el contrato de datos (esquema en Apicurio),
- las ventanas y el estado,
- qué pasa con los **datos retrasados** (periodo de gracia y descarte).

```
productor.py ──► [lecturas-temperatura] ──► app Kafka Streams ──► [medias-temperatura] ──► consumidor.py
     │                                         (Java)
     └── descarga el contrato de Apicurio y valida antes de enviar
```

Todo corre con Docker Compose. Los alumnos no necesitan tener Java ni Python instalados.

---

## 2. Qué se ha hecho

### Infraestructura (`docker-compose.yml`)

| Servicio | Imagen | Función |
|---|---|---|
| `kafka` | `apache/kafka:4.3.1` (KRaft, sin ZooKeeper) | Broker y controller en un solo nodo. La creación automática de topics está desactivada. |
| `apicurio` | `apicurio/apicurio-registry:3.1.7` | Registro de esquemas en memoria. Puerto **8085**. |
| `init` | `lab-pulso-python:1.0` | Crea los 2 topics (1 partición) y registra el esquema. Es idempotente. |
| `streams` | `lab-pulso-streams:1.0` | App Java de Kafka Streams (ventana de 60 s y 30 s de gracia, configurables por variables de entorno). |
| `tools` | `lab-pulso-python:1.0` | Contenedor para lanzar los scripts: `docker compose run --rm tools python <script>.py`. |

Las versiones están fijadas para que el laboratorio funcione sin conexión una vez descargadas las imágenes.

### Contrato de datos

- `esquemas/lectura-temperatura.schema.json`: JSON Schema 2020-12 con `camion_id` (`CAM-NNN`), `temperatura` (de −40 a 40) y `fecha_hora` (ISO UTC con `Z`).

### Scripts de Python (`python/`)

| Fichero | Qué hace |
|---|---|
| `comun.py` | Configuración, descarga del esquema desde Apicurio (REST v3) y utilidades de fechas. |
| `init_lab.py` | Crea los topics y registra el esquema. |
| `productor.py` | Escenarios del guion: `normal`, `invalida [--sin-validar]`, `tardia-aceptada`, `tardia-excesiva` y `libre`. Usa un "minuto base" fijo, 10 minutos en el pasado, para que el resultado sea reproducible. |
| `consumidor.py` | Muestra `medias` (los resultados) o `lecturas` (los mensajes en bruto, con partición, clave y timestamp de Kafka). |
| `comprobar.py` | Prueba de punta a punta que hacen los alumnos en casa: termina con `✓ TODO CORRECTO`. |

### App de Kafka Streams (`streams-app/`, Java 21, Maven)

| Clase | Qué hace |
|---|---|
| `Topologia` | Agrupa por camión, aplica la ventana de 1 minuto con gracia, guarda suma y contador en el estado y publica la media. |
| `ExtractorFechaHora` | Usa como tiempo de evento la `fecha_hora` de la lectura, no la hora de llegada a Kafka. |
| `ClasificadorRetraso` | Solo con fines didácticos: escribe en el log si cada lectura llega "a tiempo", "retrasada y aceptada" o "demasiado tarde". |
| `JsonSerdes` | Serdes JSON. Si un mensaje es ilegible, devuelve `null` y la app lo filtra sin caerse. |
| `Modelos` | `Lectura`, `Acumulador` (suma y contador) y `MediaVentana`. |
| `App` | Arranque. La caché está a 0 y el commit es cada 200 ms para que se vea cada actualización (8 → 9 → 10). |
| `TopologiaTest` | 5 tests con `TopologyTestDriver` que reproducen el guion completo. **Se ejecutan durante el `docker compose build`**: si fallan, el build falla. |

### Documentación

- `README.md`: preparación en casa, guion minuto a minuto, cómo reiniciar y problemas frecuentes.
- `GUIA_PONENTES.md`: decisiones de diseño, la regla de cierre de ventanas con la tabla del guion, respuestas a las preguntas y qué decir sobre Pulso.

---

## 3. Qué se ha probado

Se ha probado en un **Mac con Apple Silicon (arm64)** con Docker Desktop. La última prueba completa se hizo el 9 de diciembre, partiendo de cero (`docker compose down -v`) y ya con el arreglo de los logs:

- ✅ `docker compose build`: compila la app y **pasan los 5 tests**.
- ✅ `docker compose up -d`: kafka, apicurio y streams quedan en marcha; init termina con código 0.
- ✅ `comprobar.py`: termina con `✓ TODO CORRECTO`.
- ✅ `productor.py invalida`: la lectura se rechaza (`'mucho calor' is not of type 'number'`).
- ✅ El guion completo, en este orden: `normal`, `invalida`, `invalida --sin-validar`, `libre --camion CAM-013 …`, `tardia-aceptada` y `tardia-excesiva`.

**Terminal 1** (consumidor de medias), resultado real:

```
CAM-012  ventana 09:21:00–09:22:00  media   8.00 °C  (1 lecturas)   ← normal
CAM-012  ventana 09:21:00–09:22:00  media   9.00 °C  (2 lecturas)
CAM-012  ventana 09:21:00–09:22:00  media  10.00 °C  (3 lecturas)
CAM-013  ventana 09:21:00–09:22:00  media   5.00 °C  (1 lecturas)   ← prueba con "libre"
CAM-012  ventana 09:22:00–09:23:00  media   7.00 °C  (1 lecturas)   ← tardia-aceptada
CAM-012  ventana 09:21:00–09:22:00  media   9.00 °C  (4 lecturas)   ← la retrasada cambia la media
CAM-012  ventana 09:22:00–09:23:00  media   7.00 °C  (2 lecturas)   ← tardia-excesiva: la de 30 °C se descarta
```

**Terminal 2** (`docker compose logs -f streams`), resultado real (resumido):

```
WARN json - MENSAJE DESCARTADO en 'lecturas-temperatura': no cumple el formato esperado -> {... "temperatura": "mucho calor" ...}
INFO retrasos - CAM-012 6.0 °C | evento 09:21:50 | ventana 09:21:00-09:22:00 (cierra 09:22:30) | tiempo del flujo 09:22:10 | RETRASADA pero dentro del periodo de gracia -> SE ACEPTA y la media se actualiza
INFO retrasos - CAM-012 30.0 °C | evento 09:21:55 | ventana 09:21:00-09:22:00 (cierra 09:22:30) | tiempo del flujo 09:22:40 | DEMASIADO TARDE: la ventana ya se cerró -> Kafka Streams la DESCARTA
```

No se ha probado:

- ❌ Windows con WSL2.
- ❌ Un Mac Intel o Linux x86.
- ❌ Un ensayo de la clase cronometrado.

---

## 4. Pendiente

### ✅ Resuelto: la app de Streams no mostraba ningún log

Antes, la **Terminal 2** del guion (`docker compose logs -f streams`) salía vacía, con solo este aviso:

```
SLF4J: Defaulting to no-operation (NOP) logger implementation
```

**Causa:** Kafka 4.3.1 trae `slf4j-api 1.7.36`, y el `pom.xml` usaba `slf4j-simple 2.0.16`. Las dos versiones son incompatibles, así que SLF4J descartaba todos los logs sin avisar. Sin ellos no se veían los veredictos del `ClasificadorRetraso` ni el aviso del mensaje inválido.

**Arreglo (9 de diciembre):** en `streams-app/pom.xml` se ha añadido `slf4j-api` en la misma versión que `slf4j-simple` (`${slf4j.version}`, 2.0.16). Se ha reconstruido la imagen y se ha vuelto a probar todo (ver la sección 3).

> ⚠️ Esto cambia la imagen `lab-pulso-streams:1.0`. Quien la tuviera construida antes debe ejecutar `docker compose build streams`.

**Detalle menor:** al arrancar, Kafka escribe dos `WARN` ajenos al laboratorio, uno sobre el `processing exception handler` y otro sobre `state.dir` en `/tmp`. Se pueden ignorar, pero conviene avisar en clase de que no son errores.

### 🟠 Antes de mandarlo a los alumnos

1. **Subirlo a un repositorio git.** Ahora mismo la carpeta no es un repositorio. El README usa `git clone <URL-DEL-REPO>` y `git pull`: hay que crear el repo y poner la URL real.
2. **Probarlo en Windows (WSL2)** siguiendo solo el README.
3. **Hacer un ensayo de los 25 minutos** cronometrado.
4. **Etiquetar la versión** (`git tag v1.0`). A partir de ahí no se deben tocar `docker-compose.yml`, los `Dockerfile` ni `requirements.txt`, porque cualquier cambio obliga a descargar o compilar otra vez en clase.
5. **Preparar el plan B sin red:** `docker save … -o lab-pulso.tar` en un USB, con una versión x86 y otra ARM (ver `GUIA_PONENTES.md`).

### 🟡 Por confirmar

- En `GUIA_PONENTES.md` pone "el procesamiento principal es Flink (si es lo que dice la ADR)". Hay que comprobarlo en la ADR de Pulso y ajustar el texto.

---

## 5. Notas sobre este zip

- No incluye `python/.estado_lab.json` (estado local del productor) ni `__pycache__`. Se generan solos.
- No incluye imágenes de Docker: se construyen con `docker compose build`.
- Para probarlo desde cero: `docker compose down -v && docker compose up -d --build` y después `docker compose run --rm tools python comprobar.py`.
