package cl.duoc.pedidos360.kafkaadmin.admin.dto;

import java.util.List;
import java.util.Map;

/**
 * Detalle de un tópico.
 * particionesSubReplicadas: cuántas particiones tienen menos réplicas sincronizadas que réplicas
 * (0 con el clúster sano; con un broker caído, todas las que tenían copia en él).
 */
public record TopicDetalle(
        String nombre,
        int particiones,
        int replicationFactor,
        boolean protegido,
        int particionesSubReplicadas,
        Map<String, String> configuracion,
        List<ParticionDetalle> detalleParticiones) {
}
