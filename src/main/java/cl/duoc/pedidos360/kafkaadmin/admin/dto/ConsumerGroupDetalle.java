package cl.duoc.pedidos360.kafkaadmin.admin.dto;

import java.util.List;

/** Detalle de un consumer group: miembros, offsets por partición y lag total. */
public record ConsumerGroupDetalle(
        String groupId,
        String estado,
        int coordinador,
        List<MiembroDetalle> miembros,
        List<OffsetParticion> offsets,
        long lagTotal) {
}
