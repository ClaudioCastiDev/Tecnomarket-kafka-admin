package cl.duoc.pedidos360.kafkaadmin.admin.dto;

/** Un consumer group y su estado (Stable, Empty, PreparingRebalance, Dead, ...). */
public record ConsumerGroupResumen(String groupId, String estado) {
}
