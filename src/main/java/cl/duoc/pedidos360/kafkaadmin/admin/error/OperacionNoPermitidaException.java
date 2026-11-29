package cl.duoc.pedidos360.kafkaadmin.admin.error;

/**
 * La operación se rechaza por una regla de administración: borrar la topología base, tocar un
 * tópico interno, crear un tópico que ya existe o resetear offsets de un grupo activo: 409.
 */
public class OperacionNoPermitidaException extends RuntimeException {
    public OperacionNoPermitidaException(String mensaje) {
        super(mensaje);
    }
}
