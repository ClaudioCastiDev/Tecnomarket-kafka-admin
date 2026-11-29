package cl.duoc.pedidos360.kafkaadmin.admin.dto;

/** Un broker vivo del clúster. rack es null si no se configuró broker.rack. */
public record BrokerInfo(int id, String host, int puerto, String rack) {
}
