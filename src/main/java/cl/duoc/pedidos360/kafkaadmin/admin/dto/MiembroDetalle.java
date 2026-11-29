package cl.duoc.pedidos360.kafkaadmin.admin.dto;

import java.util.List;

/** Un consumidor activo del grupo y las particiones que tiene asignadas ("tópico-partición"). */
public record MiembroDetalle(String consumerId, String clientId, String host, List<String> particiones) {
}
