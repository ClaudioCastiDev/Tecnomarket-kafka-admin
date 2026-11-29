package cl.duoc.pedidos360.kafkaadmin.admin.dto;

/** A dónde se mueven los offsets de un consumer group al reiniciarlos. */
public enum DestinoOffset {
    /** Al inicio: el grupo vuelve a procesar todo lo que el tópico aún retiene. */
    EARLIEST,
    /** Al final: el grupo descarta lo pendiente y sigue solo con los mensajes nuevos. */
    LATEST
}
