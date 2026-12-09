package es.utad.pulso.lab;

import es.utad.pulso.lab.Modelos.Acumulador;
import es.utad.pulso.lab.Modelos.Lectura;
import es.utad.pulso.lab.Modelos.MediaVentana;
import java.time.Duration;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.WindowStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Temperatura media por camión y minuto.
 *
 *   lecturas-temperatura ──► agrupar por camión ──► ventana de 1 min ──► suma y contador ──► medias-temperatura
 */
public final class Topologia {

    public static final String TOPIC_ENTRADA = "lecturas-temperatura";
    public static final String TOPIC_SALIDA = "medias-temperatura";
    public static final String STORE = "temperatura-por-minuto";

    private static final Logger log = LoggerFactory.getLogger("lab.topologia");

    private Topologia() {}

    public static Topology construir(Duration tamanoVentana, Duration gracia) {
        Serde<Lectura> lecturaSerde = JsonSerdes.de(Lectura.class);
        Serde<Acumulador> acumuladorSerde = JsonSerdes.de(Acumulador.class);
        Serde<MediaVentana> mediaSerde = JsonSerdes.de(MediaVentana.class);

        StreamsBuilder builder = new StreamsBuilder();

        builder.stream(TOPIC_ENTRADA, Consumed.with(Serdes.String(), lecturaSerde)
                        .withTimestampExtractor(new ExtractorFechaHora()))      // tiempo de evento = fecha_hora

                .filter((camion, lectura) -> {
                    boolean valida = lectura != null && lectura.esValida();
                    if (lectura != null && !valida) log.warn("MENSAJE DESCARTADO: lectura incompleta {}", lectura);
                    return valida;
                })

                .processValues(() -> new ClasificadorRetraso(tamanoVentana, gracia))  // solo explica en el log

                // ── 1. AGRUPACIÓN: una media por camión (la clave del mensaje es el camion_id) ──
                .groupByKey(Grouped.with(Serdes.String(), lecturaSerde))

                // ── 2. VENTANA: bloques de 1 minuto + periodo de gracia para lecturas retrasadas ──
                .windowedBy(TimeWindows.ofSizeAndGrace(tamanoVentana, gracia))

                // ── 3. ESTADO: guardamos suma y contador por (camión, ventana) en un state store ──
                .aggregate(
                        Acumulador::vacio,
                        (camion, lectura, acumulado) -> acumulado.sumar(lectura.temperatura()),
                        Materialized.<String, Acumulador, WindowStore<Bytes, byte[]>>as(STORE)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(acumuladorSerde))

                // Cada actualización de una ventana se emite como un mensaje nuevo
                .toStream()
                .map((ventana, acumulado) -> KeyValue.pair(ventana.key(), MediaVentana.de(ventana, acumulado)))
                .to(TOPIC_SALIDA, Produced.with(Serdes.String(), mediaSerde));

        return builder.build();
    }
}
