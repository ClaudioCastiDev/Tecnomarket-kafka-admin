package cl.duoc.pedidos360.kafkaadmin.admin.dto;

import java.util.List;

/** Estado del clúster: id, broker que actúa de controller y brokers vivos. */
public record ClusterInfo(String clusterId, int controllerId, int brokersVivos, List<BrokerInfo> brokers) {
}
