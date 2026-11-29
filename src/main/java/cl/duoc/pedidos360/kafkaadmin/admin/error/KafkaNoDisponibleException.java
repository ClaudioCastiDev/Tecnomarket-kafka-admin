package cl.duoc.pedidos360.kafkaadmin.admin.error;

/** No se pudo comunicar con Kafka (brokers caídos o error inesperado del clúster): 503. */
public class KafkaNoDisponibleException extends RuntimeException {
    public KafkaNoDisponibleException(String mensaje) {
        super(mensaje);
    }
}
