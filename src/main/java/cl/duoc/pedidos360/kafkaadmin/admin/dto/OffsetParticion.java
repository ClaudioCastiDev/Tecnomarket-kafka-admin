package cl.duoc.pedidos360.kafkaadmin.admin.dto;

/**
 * Avance de un consumer group en una partición.
 * <ul>
 * <li>offsetConfirmado: siguiente mensaje que el grupo leerá (lo último confirmado).</li>
 * <li>logEndOffset: offset del próximo mensaje que se escribirá en la partición.</li>
 * <li>lag: mensajes pendientes = logEndOffset - offsetConfirmado.</li>
 * </ul>
 * El lag se calcula con los offsets CONFIRMADOS: no equivale necesariamente a procesamiento de
 * negocio terminado.
 */
public record OffsetParticion(String topico, int particion, long offsetConfirmado, long logEndOffset, long lag) {
}
