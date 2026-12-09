package es.utad.pulso.lab;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class App {

    private static final Logger log = LoggerFactory.getLogger("lab.app");

    private App() {}

    public static Properties configuracion(String bootstrap) {
        Properties p = new Properties();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, "lab-temperatura-pulso");
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        // Para el laboratorio queremos ver CADA actualización (8 -> 9 -> 10) al momento:
        //  - sin caché de los state stores (si no, agrupa actualizaciones y solo verías la última)
        //  - commit frecuente (por defecto 30 s)
        // En producción normalmente NO se hace así: la caché reduce mucho el tráfico de salida.
        p.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0L);
        p.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 200L);
        return p;
    }

    public static void main(String[] args) throws InterruptedException {
        String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:9092");
        Duration ventana = Duration.ofSeconds(Long.parseLong(System.getenv().getOrDefault("VENTANA_SEGUNDOS", "60")));
        Duration gracia = Duration.ofSeconds(Long.parseLong(System.getenv().getOrDefault("GRACIA_SEGUNDOS", "30")));

        Topology topologia = Topologia.construir(ventana, gracia);
        log.info("Ventana {} s, periodo de gracia {} s", ventana.toSeconds(), gracia.toSeconds());
        log.info("Topología:\n{}", topologia.describe());

        KafkaStreams streams = new KafkaStreams(topologia, configuracion(bootstrap));
        streams.setStateListener((nuevo, anterior) -> log.info("Estado: {} -> {}", anterior, nuevo));

        CountDownLatch fin = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close(Duration.ofSeconds(10));
            fin.countDown();
        }));
        streams.start();
        fin.await();
    }
}
