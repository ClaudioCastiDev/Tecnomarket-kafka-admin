package cl.duoc.pedidos360.kafkaadmin.admin.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/** Reinicia los offsets de un consumer group en un tópico. */
public record ResetOffsetsRequest(
        @NotBlank(message = "El tópico es obligatorio")
        String topico,
        @NotNull(message = "destino es obligatorio (EARLIEST o LATEST)")
        DestinoOffset destino) {
}
