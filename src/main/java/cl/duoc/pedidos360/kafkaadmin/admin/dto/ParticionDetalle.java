package cl.duoc.pedidos360.kafkaadmin.admin.dto;

import java.util.List;

/**
 * Una partición de un tópico.
 * <ul>
 * <li>leader: broker que atiende las lecturas y escrituras (-1 si no hay líder).</li>
 * <li>replicas: brokers que tienen una copia.</li>
 * <li>isr: réplicas sincronizadas (in-sync). Si un broker cae, sale del ISR.</li>
 * </ul>
 */
public record ParticionDetalle(int particion, int leader, List<Integer> replicas, List<Integer> isr) {
}
