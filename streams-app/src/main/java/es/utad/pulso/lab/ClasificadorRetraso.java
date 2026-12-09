package es.utad.pulso.lab;

import es.utad.pulso.lab.Modelos.Lectura;
import java.time.Duration;
import java.time.Instant;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Solo para el laboratorio: no cambia los datos, explica en el log qué va a pasar con cada lectura.
 *
 * Kafka Streams descarta en silencio las lecturas que llegan cuando su ventana ya se cerró
 * (solo suma la métrica dropped-records). Este paso replica la misma regla para que se vea:
 *   ventana cerrada  <=>  tiempo del flujo >= fin de la ventana + periodo de gracia
 * El tiempo del flujo es el mayor fecha_hora visto hasta ahora en la partición; NO es el reloj.
 */
public class ClasificadorRetraso implements FixedKeyProcessor<String, Lectura, Lectura> {

    private static final Logger log = LoggerFactory.getLogger("lab.retrasos");

    private final long tamanoMs;
    private final long graciaMs;
    private FixedKeyProcessorContext<String, Lectura> contexto;

    public ClasificadorRetraso(Duration tamano, Duration gracia) {
        this.tamanoMs = tamano.toMillis();
        this.graciaMs = gracia.toMillis();
    }

    @Override
    public void init(FixedKeyProcessorContext<String, Lectura> contexto) {
        this.contexto = contexto;
    }

    @Override
    public void process(FixedKeyRecord<String, Lectura> registro) {
        long evento = registro.timestamp();
        long tiempoFlujo = contexto.currentStreamTimeMs();
        long inicio = evento - Math.floorMod(evento, tamanoMs);
        long fin = inicio + tamanoMs;
        long cierre = fin + graciaMs;

        String veredicto;
        if (tiempoFlujo < fin) {
            veredicto = "A TIEMPO";
        } else if (tiempoFlujo < cierre) {
            veredicto = "RETRASADA pero dentro del periodo de gracia -> SE ACEPTA y la media se actualiza";
        } else {
            veredicto = "DEMASIADO TARDE: la ventana ya se cerró -> Kafka Streams la DESCARTA";
        }
        log.info("{} {} °C | evento {} | ventana {}-{} (cierra {}) | tiempo del flujo {} | {}",
                registro.key(), registro.value().temperatura(), hhmmss(evento),
                hhmmss(inicio), hhmmss(fin), hhmmss(cierre), hhmmss(tiempoFlujo), veredicto);

        contexto.forward(registro);
    }

    private static String hhmmss(long ms) {
        return Instant.ofEpochMilli(ms).toString().substring(11, 19);
    }
}
