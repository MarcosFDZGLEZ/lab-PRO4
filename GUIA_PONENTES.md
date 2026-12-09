# Guía para ponentes (no hace falta que la lean los compañeros)

## Antes de mandar el repositorio

1. **Probadlo de principio a fin en un Windows (WSL2) y en un Mac con Apple Silicon** siguiendo solo el README.
   El build ejecuta los tests de `TopologiaTest`, que reproducen el guion completo (8→9→10, tardía aceptada → 9, tardía excesiva → descartada, mensaje inválido no rompe la app). Si el build pasa, la lógica del guion está comprobada.
2. Haced una pasada real de los 25 minutos cronometrada.
3. Etiquetad la versión (`git tag v1.0`) y no toquéis `docker-compose.yml`, los `Dockerfile` ni `requirements.txt` después de mandarlo: cualquier cambio obliga a descargar/compilar otra vez en clase. Los cambios a scripts Python o a la documentación no cuestan nada.
4. Plan B sin red: `docker save apache/kafka:4.3.1 apicurio/apicurio-registry:3.1.7 lab-pulso-python:1.0 lab-pulso-streams:1.0 -o lab-pulso.tar` en un USB (`docker load -i lab-pulso.tar`). Ojo: una imagen exportada en x86 no sirve en un Mac ARM y viceversa.

## Decisiones de diseño (por si os preguntan)

| Decisión | Motivo |
|---|---|
| `TimestampExtractor` con `fecha_hora` | Sin él, Kafka Streams usa la hora de llegada a Kafka y la lectura "retrasada" cae en la ventana actual. El productor **no** pone timestamp al registro a propósito: así se ve la diferencia en `consumidor.py lecturas`. |
| Caché de state stores a 0 y commit cada 200 ms | Para ver cada actualización (8→9→10). Con la configuración por defecto se agrupan y solo verías 10 (o nada durante 30 s). **En producción no se hace así.** |
| Topics de 1 partición | El tiempo del flujo avanza por partición. Con varias, el evento que "empuja" el tiempo podría ir a otra partición y la lectura tardía se aceptaría. En producción hay varias particiones y se razona por clave. |
| Sin `suppress(untilWindowCloses)` | Ocultaría la actualización 10→9, que es lo que queremos enseñar. Con `suppress` solo se emite el resultado final al cerrar la ventana (menos ruido, más latencia). Buen tema para la parte de alternativas. |
| Validación en Python con `jsonschema` + esquema descargado de Apicurio (REST v3) | Apicurio no tiene serdes oficiales para Python. Así queda claro que **valida el cliente**: Apicurio guarda y sirve el contrato, no inspecciona los mensajes que pasan por Kafka. En Java/producción se usarían los serdes de Apicurio o compatibles con Confluent. |
| Deserializador que devuelve `null` y se filtra | Un mensaje malo (`--sin-validar`) no tumba la app. En producción se usaría un `DeserializationExceptionHandler` y/o una cola de mensajes muertos (DLQ). |
| `ClasificadorRetraso` | Kafka Streams descarta las lecturas tardías **sin avisar** (solo la métrica `dropped-records`). Este paso replica la regla para que se vea en el log. No es necesario en una app real. |
| Minuto base 10 min en el pasado, guardado en `python/.estado_lab.json` | Resultados reproducibles. Cada `productor.py normal` usa un minuto posterior al anterior, porque el tiempo del flujo nunca retrocede. |

## La regla que hay que explicar

```
ventana [inicio, fin)        cierre = fin + gracia
tiempo del flujo = mayor fecha_hora vista en la partición (NO el reloj)

tiempo del flujo <  fin     → a tiempo
fin <= t. flujo  <  cierre  → retrasada, se acepta y la media se reemite
t. flujo >= cierre          → descartada
```

Con el guion (minuto base B, ventana de 60 s, gracia de 30 s):

| Envío | fecha_hora | Tiempo del flujo | Resultado |
|---|---|---|---|
| normal 8 °C | B+10 | B+10 | media 8 |
| normal 10 °C | B+25 | B+25 | media 9 |
| normal 12 °C | B+40 | B+40 | media 10 |
| tardia-aceptada 7 °C | B+70 | B+70 | 2.º minuto: 7 |
| tardia-aceptada 6 °C | B+50 | B+70 (< B+90) | 1.er minuto: **9** |
| tardia-excesiva 7 °C | B+100 | B+100 | 2.º minuto: 7 |
| tardia-excesiva 30 °C | B+55 | B+100 (≥ B+90) | **descartada** |

Si alguien ejecuta los pasos desordenados (p. ej. `tardia-aceptada` después de `tardia-excesiva`), la lectura se descarta: es correcto y sirve para explicar que el tiempo del flujo no retrocede. Para empezar de cero: `docker compose down -v && docker compose up -d` y otra vez `productor.py normal`.

## Respuestas a las preguntas

1. **Clave = camión.** Todas las lecturas de un camión van a la misma partición: se conservan en orden y la misma instancia de Kafka Streams tiene todo su estado. `groupByKey` no necesita reparticionar.
2. **La media cambia** porque la ventana sigue abierta durante el periodo de gracia: Kafka Streams actualiza el estado (suma y contador) y emite el resultado nuevo. Los resultados son actualizaciones, no valores definitivos (por eso existe `suppress`).
3. **No.** El mensaje sigue en el topic `lecturas-temperatura` hasta que lo borre la retención del topic. Lo que se descarta es su efecto en esa ventana. Otra aplicación, o esta misma con otra ventana o más gracia reprocesando desde el principio, lo podría usar.

## Qué decir sobre Pulso

- Este patrón (agregación por ventanas sobre la telemetría, con clave de vehículo) es el que usaría Pulso para alertas de temperatura de la cadena de frío.
- Dejad claro que en nuestra arquitectura el procesamiento principal es Flink (si es lo que dice la ADR): Kafka Streams encaja cuando la lógica vive dentro de un microservicio Java y no queremos operar un clúster aparte.
