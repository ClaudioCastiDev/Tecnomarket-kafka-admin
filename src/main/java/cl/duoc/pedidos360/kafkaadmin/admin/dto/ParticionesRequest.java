package cl.duoc.pedidos360.kafkaadmin.admin.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

/** Nuevo total de particiones. Kafka solo permite aumentarlas (lo valida KafkaTopicService). */
public record ParticionesRequest(
        @NotNull(message = "total es obligatorio")
        @Min(value = 2, message = "El total debe ser al menos 2")
        @Max(value = 12, message = "Máximo 12 particiones")
        Integer total) {
}
