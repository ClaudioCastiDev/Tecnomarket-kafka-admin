package cl.duoc.pedidos360.kafkaadmin.admin.error;

/** El tópico o consumer group pedido no existe: se responde 404. */
public class RecursoNoEncontradoException extends RuntimeException {
    public RecursoNoEncontradoException(String mensaje) {
        super(mensaje);
    }
}
