package cl.duoc.pedidos360.kafkaadmin.admin.dto;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Pattern;

/**
 * Configuraciones de un tópico que se pueden modificar. Todas son opcionales, pero se exige al
 * menos una. Solo se cambian las que vienen; el resto se mantiene.
 */
public record ConfigTopicRequest(
        @Min(value = 60000, message = "La retención mínima es 60000 ms (1 minuto)")
        Long retentionMs,

        @Pattern(regexp = "delete|compact|compact,delete",
                message = "cleanupPolicy debe ser delete, compact o compact,delete")
        String cleanupPolicy,

        @Min(value = 1, message = "minInsyncReplicas debe ser al menos 1")
        @Max(value = 3, message = "minInsyncReplicas no puede ser mayor que 3")
        Integer minInsyncReplicas) {

    @AssertTrue(message = "Indica al menos una configuración: retentionMs, cleanupPolicy o minInsyncReplicas")
    public boolean isAlgunCambio() {
        return retentionMs != null || cleanupPolicy != null || minInsyncReplicas != null;
    }
}
