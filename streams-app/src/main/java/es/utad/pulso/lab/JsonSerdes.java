package es.utad.pulso.lab;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Serdes JSON con Jackson.
 * Si un mensaje no se puede leer, el deserializador devuelve null y lo registra en el log:
 * la aplicación lo filtra y sigue funcionando (no se cae por un mensaje malo).
 */
public final class JsonSerdes {

    private static final Logger log = LoggerFactory.getLogger("lab.json");
    static final ObjectMapper MAPPER = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private JsonSerdes() {}

    public static <T> Serde<T> de(Class<T> tipo) {
        Serializer<T> serializador = (topic, dato) -> {
            if (dato == null) return null;
            try {
                return MAPPER.writeValueAsBytes(dato);
            } catch (Exception e) {
                throw new SerializationException("No se pudo serializar " + tipo.getSimpleName(), e);
            }
        };
        Deserializer<T> deserializador = (topic, bytes) -> {
            if (bytes == null) return null;
            try {
                return MAPPER.readValue(bytes, tipo);
            } catch (Exception e) {
                log.warn("MENSAJE DESCARTADO en '{}': no cumple el formato esperado -> {}",
                        topic, new String(bytes, StandardCharsets.UTF_8));
                return null;
            }
        };
        return Serdes.serdeFrom(serializador, deserializador);
    }
}
