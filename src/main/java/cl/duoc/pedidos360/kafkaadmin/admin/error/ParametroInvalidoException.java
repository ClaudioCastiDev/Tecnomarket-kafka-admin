package cl.duoc.pedidos360.kafkaadmin.admin.error;

/**
 * Los datos pasan la validación de cada campo, pero no son coherentes entre sí o con el estado
 * del clúster (más réplicas que brokers, min.insync.replicas mayor que las réplicas, reducir
 * particiones, ...): 400.
 */
public class ParametroInvalidoException extends RuntimeException {
    public ParametroInvalidoException(String mensaje) {
        super(mensaje);
    }
}
