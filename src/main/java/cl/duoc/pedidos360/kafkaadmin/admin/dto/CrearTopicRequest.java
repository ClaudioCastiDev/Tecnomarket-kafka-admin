package cl.duoc.pedidos360.kafkaadmin.admin.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

/**
 * Datos para crear un tópico. Cada campo se valida aquí; la coherencia entre campos y con el
 * clúster (réplicas vs. brokers, min ISR vs. réplicas) se valida en KafkaTopicService.
 * <p>
 * minInsyncReplicas es obligatorio a propósito: si se omitiera, el tópico heredaría el valor
 * del broker (2) y un tópico de 1 réplica no aceptaría escrituras con acks=all.
 */
public record CrearTopicRequest(
        @NotBlank(message = "El nombre es obligatorio")
        @Size(max = 249, message = "El nombre admite hasta 249 caracteres")
        @Pattern(regexp = "^(?!__)[A-Za-z0-9._-]+$",
                message = "Solo letras, números, punto, guion y guion bajo; no puede empezar con '__' (tópicos internos)")
        String nombre,

        @NotNull(message = "particiones es obligatorio")
        @Min(value = 1, message = "Debe tener al menos 1 partición")
        @Max(value = 12, message = "Máximo 12 particiones")
        Integer particiones,

        @NotNull(message = "replicas es obligatorio")
        @Min(value = 1, message = "Debe tener al menos 1 réplica")
        @Max(value = 3, message = "Máximo 3 réplicas (el clúster tiene 3 brokers)")
        Integer replicas,

        @NotNull(message = "retentionMs es obligatorio")
        @Min(value = 60000, message = "La retención mínima es 60000 ms (1 minuto)")
        Long retentionMs,

        @NotBlank(message = "cleanupPolicy es obligatorio")
        @Pattern(regexp = "delete|compact|compact,delete",
                message = "cleanupPolicy debe ser delete, compact o compact,delete")
        String cleanupPolicy,

        @NotNull(message = "minInsyncReplicas es obligatorio")
        @Min(value = 1, message = "minInsyncReplicas debe ser al menos 1")
        @Max(value = 3, message = "minInsyncReplicas no puede ser mayor que 3")
        Integer minInsyncReplicas) {
}
