package es.utad.pulso.lab;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Reproduce el laboratorio completo sin Kafka real. Si estos tests fallan, el guion de clase no es fiable. */
class TopologiaTest {

    private static final Instant BASE = Instant.parse("2026-12-08T10:00:00Z");

    private TopologyTestDriver driver;
    private TestInputTopic<String, String> entrada;
    private TestOutputTopic<String, String> salida;

    @BeforeEach
    void preparar() {
        var props = App.configuracion("no-se-usa:9092");
        driver = new TopologyTestDriver(Topologia.construir(Duration.ofMinutes(1), Duration.ofSeconds(30)), props);
        entrada = driver.createInputTopic(Topologia.TOPIC_ENTRADA, new StringSerializer(), new StringSerializer());
        salida = driver.createOutputTopic(Topologia.TOPIC_SALIDA, new StringDeserializer(), new StringDeserializer());
    }

    @AfterEach
    void cerrar() {
        driver.close();
    }

    private void enviar(String camion, Object temperatura, int segundo) {
        String temp = temperatura instanceof String s ? "\"" + s + "\"" : String.valueOf(temperatura);
        String fecha = BASE.plusSeconds(segundo).toString();
        entrada.pipeInput(camion, "{\"camion_id\":\"" + camion + "\",\"temperatura\":" + temp
                + ",\"fecha_hora\":\"" + fecha + "\"}");
    }

    private List<JsonNode> leer() throws Exception {
        var resultado = new java.util.ArrayList<JsonNode>();
        for (String v : salida.readValuesToList()) resultado.add(JsonSerdes.MAPPER.readTree(v));
        return resultado;
    }

    private void enviarNormal() {
        enviar("CAM-012", 8.0, 10);
        enviar("CAM-012", 10.0, 25);
        enviar("CAM-012", 12.0, 40);
    }

    @Test
    void mediaAcumuladaSeEmiteEnCadaLectura() throws Exception {
        enviarNormal();
        List<JsonNode> r = leer();
        assertEquals(3, r.size());
        assertEquals(8.0, r.get(0).get("media").asDouble(), 1e-9);
        assertEquals(9.0, r.get(1).get("media").asDouble(), 1e-9);
        assertEquals(10.0, r.get(2).get("media").asDouble(), 1e-9);
        assertEquals("2026-12-08T10:00:00Z", r.get(2).get("ventana_inicio").asText());
        assertEquals("2026-12-08T10:01:00Z", r.get(2).get("ventana_fin").asText());
    }

    @Test
    void lecturaRetrasadaDentroDeLaGraciaActualizaLaMedia() throws Exception {
        enviarNormal();
        leer();
        enviar("CAM-012", 7.0, 70);   // minuto siguiente: tiempo del flujo = 10:01:10
        enviar("CAM-012", 6.0, 50);   // retrasada; su ventana cierra a las 10:01:30
        List<JsonNode> r = leer();
        assertEquals(2, r.size());
        assertEquals("2026-12-08T10:01:00Z", r.get(0).get("ventana_inicio").asText());
        assertEquals("2026-12-08T10:00:00Z", r.get(1).get("ventana_inicio").asText());
        assertEquals(9.0, r.get(1).get("media").asDouble(), 1e-9);
        assertEquals(4, r.get(1).get("lecturas").asLong());
    }

    @Test
    void lecturaDemasiadoTardeSeDescarta() throws Exception {
        enviarNormal();
        enviar("CAM-012", 7.0, 70);
        enviar("CAM-012", 6.0, 50);
        leer();
        enviar("CAM-012", 7.0, 100);  // tiempo del flujo = 10:01:40 > cierre 10:01:30
        enviar("CAM-012", 30.0, 55);  // demasiado tarde
        List<JsonNode> r = leer();
        assertEquals(1, r.size(), "solo debe salir la actualización del segundo minuto");
        assertEquals("2026-12-08T10:01:00Z", r.get(0).get("ventana_inicio").asText());
        assertEquals(7.0, r.get(0).get("media").asDouble(), 1e-9);
    }

    @Test
    void esperarEnElRelojNoCierraLaVentana() throws Exception {
        enviarNormal();
        leer();
        // Pasan 5 minutos de reloj, pero no llega ningún evento nuevo: el tiempo del flujo no avanza.
        driver.advanceWallClockTime(Duration.ofMinutes(5));
        enviar("CAM-012", 6.0, 50);
        List<JsonNode> r = leer();
        assertEquals(1, r.size());
        assertEquals(9.0, r.get(0).get("media").asDouble(), 1e-9);
    }

    @Test
    void mensajeQueIncumpleElContratoNoRompeLaAplicacion() throws Exception {
        enviar("CAM-099", "mucho calor", 5);
        assertTrue(salida.isEmpty());
        enviarNormal();
        assertEquals(3, leer().size());
    }
}
