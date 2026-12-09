package es.utad.pulso.lab;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import org.apache.kafka.streams.kstream.Windowed;

/** Tipos de datos del laboratorio. */
public final class Modelos {

    private Modelos() {}

    /** Mensaje de entrada (mismo contrato que el esquema registrado en Apicurio). */
    public record Lectura(
            @JsonProperty("camion_id") String camionId,
            @JsonProperty("temperatura") Double temperatura,
            @JsonProperty("fecha_hora") String fechaHora) {

        /** Validación defensiva: el productor debería validar, pero el consumidor no debe fiarse. */
        public boolean esValida() {
            if (camionId == null || temperatura == null || fechaHora == null) return false;
            try {
                Instant.parse(fechaHora);
                return true;
            } catch (RuntimeException e) {
                return false;
            }
        }

        public long instanteMs() {
            return Instant.parse(fechaHora).toEpochMilli();
        }
    }

    /** ESTADO de cada ventana: no guardamos la media, sino suma y contador. */
    public record Acumulador(double suma, long contador) {
        public static Acumulador vacio() {
            return new Acumulador(0.0, 0);
        }

        public Acumulador sumar(double temperatura) {
            return new Acumulador(suma + temperatura, contador + 1);
        }

        public double media() {
            return contador == 0 ? 0.0 : suma / contador;
        }
    }

    /** Mensaje de salida: una media por camión y ventana. */
    public record MediaVentana(
            @JsonProperty("camion_id") String camionId,
            @JsonProperty("ventana_inicio") String ventanaInicio,
            @JsonProperty("ventana_fin") String ventanaFin,
            @JsonProperty("media") double media,
            @JsonProperty("lecturas") long lecturas) {

        public static MediaVentana de(Windowed<String> ventana, Acumulador acc) {
            return new MediaVentana(
                    ventana.key(),
                    Instant.ofEpochMilli(ventana.window().start()).toString(),
                    Instant.ofEpochMilli(ventana.window().end()).toString(),
                    acc.media(),
                    acc.contador());
        }
    }
}
