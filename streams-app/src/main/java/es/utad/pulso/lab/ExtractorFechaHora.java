package es.utad.pulso.lab;

import es.utad.pulso.lab.Modelos.Lectura;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

/**
 * TIEMPO DE EVENTO.
 * Por defecto Kafka Streams usa el timestamp del registro de Kafka (la hora a la que llegó).
 * Aquí le decimos que use la hora a la que el sensor tomó la lectura: el campo fecha_hora.
 * Sin esto, una lectura retrasada caería en la ventana de "ahora" y no en la suya.
 */
public class ExtractorFechaHora implements TimestampExtractor {

    @Override
    public long extract(ConsumerRecord<Object, Object> registro, long tiempoParticion) {
        if (registro.value() instanceof Lectura lectura && lectura.esValida()) {
            return lectura.instanteMs();
        }
        // Mensaje ilegible: no dejamos que mueva el tiempo del flujo (se filtrará después).
        return Math.max(tiempoParticion, 0L);
    }
}
