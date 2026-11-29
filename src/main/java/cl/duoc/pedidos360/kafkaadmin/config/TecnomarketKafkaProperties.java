package cl.duoc.pedidos360.kafkaadmin.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Tópicos de TecnoMarket leídos desde el bloque {@code tecnomarket.kafka} del application.yml.
 * <p>
 * Así ningún nombre ni parámetro de Kafka queda escrito a mano en el código (mismo criterio que
 * {@code tecnomarket.rabbit} en los otros servicios). Si falta un valor o es inválido, la
 * aplicación no arranca (@Validated).
 */
@Validated
@ConfigurationProperties(prefix = "tecnomarket.kafka")
public record TecnomarketKafkaProperties(
        @Valid @NotNull Topics topics,
        @Valid @NotNull Dlt dlt) {

    /** pedidos: ciclo de vida del pedido. inventario: resultado del descuento de stock. */
    public record Topics(@Valid @NotNull Topico pedidos, @Valid @NotNull Topico inventario) {
    }

    /** Parámetros de administración de un tópico. */
    public record Topico(
            @NotBlank String nombre,
            @Min(1) int particiones,
            @Min(1) int replicas,
            @Min(60000) long retentionMs,
            @NotBlank String cleanupPolicy,
            @Min(1) int minInsyncReplicas) {
    }

    /** Dead Letter Topic: mismo nombre del tópico + sufijo (".DLT"). */
    public record Dlt(@NotBlank String sufijo, @Min(60000) long retentionMs) {
    }

    /** Los tópicos base de TecnoMarket (sin sus DLT). */
    public List<Topico> base() {
        return List.of(topics.pedidos(), topics.inventario());
    }

    /** Nombre del DLT de un tópico: "tecnomarket.pedidos.eventos" -> "tecnomarket.pedidos.eventos.DLT". */
    public String nombreDlt(String topico) {
        return topico + dlt.sufijo();
    }

    /** Tópicos base y sus DLT: no se pueden eliminar desde la API. */
    public Set<String> nombresProtegidos() {
        Set<String> nombres = new LinkedHashSet<>();
        for (Topico t : base()) {
            nombres.add(t.nombre());
            nombres.add(nombreDlt(t.nombre()));
        }
        return Set.copyOf(nombres);
    }
}
