package cl.duoc.pedidos360.kafkaadmin.admin.error;

/** Kafka no respondió dentro del tiempo de espera: 504. */
public class KafkaSinRespuestaException extends RuntimeException {
    public KafkaSinRespuestaException(String mensaje) {
        super(mensaje);
    }
}
