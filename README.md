# Laboratorio: temperatura de camiones con Kafka, Apicurio y Kafka Streams

Práctica de 25 minutos de la sesión de Kafka Streams (Pulso 1.1).
Un productor Python envía lecturas de temperatura de un camión, Kafka Streams calcula la **media por camión y minuto** y veremos qué pasa cuando llegan **datos retrasados**.

```
productor.py ──► [lecturas-temperatura] ──► app Kafka Streams ──► [medias-temperatura] ──► consumidor.py
     │                                         (Java, ya hecha)
     └── descarga el contrato de Apicurio y valida antes de enviar
```

---

## 1. Antes de clase (obligatorio, ~15 min)

**Requisitos**
- Docker Desktop (en Windows con WSL2) **abierto y funcionando**.
- Unos 4 GB de RAM libres para Docker y ~2 GB de disco.
- El puerto **8085** libre.

**Pasos** (en una terminal, dentro de la carpeta del repositorio):

```bash
git clone <URL-DEL-REPO>
cd lab-kafka-streams-pulso

docker compose version                    # debe ser v2.x o superior
docker compose pull kafka apicurio        # descarga Kafka y Apicurio
docker compose build                      # construye las imágenes propias y compila la app (tarda unos minutos)
docker compose up -d                      # arranca Kafka, Apicurio y la app
docker compose run --rm tools python comprobar.py
```

Si termina con **`✓ TODO CORRECTO`**, apágalo **borrando los datos**:

```bash
docker compose down -v
```

> No lo dejes encendido hasta la clase. Lo importante es tener las imágenes descargadas: así en clase arranca en segundos y sin internet.

---

## 2. En clase

Abre **tres terminales** en la carpeta del repositorio.

### 0–4 min · Arrancar

```bash
git pull
docker compose up -d
docker compose ps -a       # kafka, apicurio y streams "running"; init y tools "exited (0)"
```

- **Terminal 1** (resultados): `docker compose run --rm tools python consumidor.py medias`
- **Terminal 2** (lo que decide Kafka Streams): `docker compose logs -f streams`
- **Terminal 3**: la usaremos para enviar lecturas.

### 4–8 min · Productor, topic, clave

Terminal 3:
```bash
docker compose run --rm tools python productor.py normal
docker compose run --rm tools python consumidor.py lecturas     # Ctrl+C para salir
```

Fíjate en: la **partición**, la **clave** (`CAM-012`) y que `timestamp_kafka` (cuándo llegó a Kafka) **no coincide** con `fecha_hora` (cuándo se midió). ¿Cuál debería usar una media "por minuto"?

### 8–12 min · El contrato (Apicurio)

```bash
docker compose run --rm tools python productor.py invalida
```

La lectura se **rechaza** porque el esquema exige un número. **Ejercicio:** abre `python/productor.py`, cambia `TEMPERATURA_INVALIDA` por un número y vuelve a ejecutar el comando.

El esquema está en http://localhost:8085/apis/registry/v3/groups/default/artifacts/lectura-temperatura/versions/1/content

Extra: `productor.py invalida --sin-validar` (con el valor original) y mira la terminal 2. ¿Quién ha validado: Apicurio o el código?

### 12–18 min · Agrupación, ventana y estado

En la terminal 1 deberías ver:
```
CAM-012  ventana 10:50:00–10:51:00  media   8.00 °C  (1 lecturas)
CAM-012  ventana 10:50:00–10:51:00  media   9.00 °C  (2 lecturas)
CAM-012  ventana 10:50:00–10:51:00  media  10.00 °C  (3 lecturas)
```
(Las horas serán otras: el productor usa un minuto de hace 10 minutos.)

**Ejercicio:** abre `streams-app/src/main/java/es/utad/pulso/lab/Topologia.java` y localiza:
1. dónde se agrupa por camión,
2. dónde se define la ventana y el periodo de gracia,
3. qué se guarda como estado (y por qué no se guarda directamente la media).

**Prueba:** el minuto de las lecturas fue hace más de 10 minutos de reloj. Envía otra lectura de ese minuto con otro camión:
```bash
docker compose run --rm tools python productor.py libre --camion CAM-013 --temperatura 5 --segundo 50
```
¿Se acepta? Mira la terminal 2: la ventana no se cierra porque pase tiempo en el reloj, sino cuando **llegan eventos** más nuevos.

### 18–23 min · Datos retrasados

```bash
docker compose run --rm tools python productor.py tardia-aceptada
```
Llega una lectura de 6 °C del primer minuto **después** de que el flujo haya pasado al minuto siguiente, pero dentro del periodo de gracia (30 s). La media cambia: `(8 + 10 + 12 + 6) / 4 = 9 °C`.

```bash
docker compose run --rm tools python productor.py tardia-excesiva
```
Ahora el tiempo del flujo pasa del cierre de la ventana y después llega una lectura antigua: **se descarta**. En la terminal 1 no aparece nada para ese minuto; la terminal 2 explica por qué.

### 23–25 min · Preguntas

1. ¿Por qué usamos el identificador del camión como clave?
2. ¿Por qué una lectura retrasada puede cambiar una media que ya habíamos mostrado?
3. Si una lectura llega demasiado tarde para la ventana, ¿significa que también se ha borrado de Kafka?

---

## Reiniciar la práctica

```bash
docker compose down -v
docker compose up -d
```

## Problemas frecuentes

| Síntoma | Solución |
|---|---|
| `unknown flag` o `'compose' is not a docker command` | Docker Compose antiguo. Actualiza Docker Desktop. Si usas el `docker-compose` (con guion) antiguo, no está soportado. |
| `Cannot connect to the Docker daemon` | Abre Docker Desktop y espera a que diga "running". |
| `port is already allocated` (8085) | Cierra lo que use ese puerto o cambia `8085:8080` en `docker-compose.yml`. |
| `init` termina con error | `docker compose logs init`. Normalmente Kafka o Apicurio aún arrancaban: `docker compose up -d` otra vez. |
| La app `streams` se reinicia o no aparece | `docker compose logs streams`. Comprueba que Docker tenga al menos 4 GB de RAM. |
| No sale ninguna media | ¿Has reutilizado el entorno sin `down -v`? El tiempo del flujo nunca retrocede: reinicia la práctica. |
| `No hay minuto base` | Ejecuta primero `productor.py normal`. |
