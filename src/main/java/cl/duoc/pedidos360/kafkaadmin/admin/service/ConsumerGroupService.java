package cl.duoc.pedidos360.kafkaadmin.admin.service;

import cl.duoc.pedidos360.kafkaadmin.admin.dto.ConsumerGroupDetalle;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.ConsumerGroupResumen;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.DestinoOffset;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.MiembroDetalle;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.OffsetParticion;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.ResetOffsetsRequest;
import cl.duoc.pedidos360.kafkaadmin.admin.error.OperacionNoPermitidaException;
import cl.duoc.pedidos360.kafkaadmin.admin.error.RecursoNoEncontradoException;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static cl.duoc.pedidos360.kafkaadmin.admin.service.KafkaFutures.esperar;

/**
 * Inspección y administración de consumer groups.
 * <p>
 * Un consumer group es un conjunto de consumidores que se reparten las particiones de un
 * tópico: cada partición la lee un solo miembro del grupo (balanceo de carga), y cada grupo
 * distinto recibe TODOS los mensajes (por ejemplo, pedidos-estado y mensajeria-analitica leen
 * el mismo tópico de inventario de forma independiente).
 *
 * <h2>Lag</h2>
 * Por partición: lag = logEndOffset - offsetConfirmado, es decir, cuántos mensajes le faltan
 * al grupo. Un lag que crece de forma sostenida indica que los consumidores no dan abasto o
 * están detenidos. Se calcula con los offsets confirmados, así que no equivale necesariamente a
 * procesamiento de negocio terminado.
 *
 * <h2>Reinicio de offsets</h2>
 * Mover los offsets a EARLIEST hace que el grupo vuelva a procesar todo lo que el tópico aún
 * retiene (reprocesar el historial, algo que RabbitMQ no permite porque borra el mensaje al
 * confirmarlo). Kafka solo lo permite con el grupo sin consumidores activos: se valida antes.
 */
@Service
public class ConsumerGroupService {

    /** Protocolo de los consumer groups (los grupos de Kafka Connect usan otro). */
    private static final String PROTOCOLO_CONSUMIDOR = "consumer";
    /** Orden de presentación: por tópico y luego por número de partición. */
    private static final Comparator<TopicPartition> POR_PARTICION =
            Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition);
    private static final Logger log = LoggerFactory.getLogger(ConsumerGroupService.class);

    private final AdminClient admin;

    public ConsumerGroupService(AdminClient admin) {
        this.admin = admin;
    }

    public List<ConsumerGroupResumen> listar() {
        Collection<GroupListing> grupos = esperar(admin.listGroups().all(), "consumer groups");
        return grupos.stream()
                .filter(g -> g.isSimpleConsumerGroup() || PROTOCOLO_CONSUMIDOR.equals(g.protocol()))
                .map(g -> new ConsumerGroupResumen(g.groupId(),
                        g.groupState().map(GroupState::toString).orElse("Unknown")))
                .sorted(Comparator.comparing(ConsumerGroupResumen::groupId))
                .toList();
    }

    public ConsumerGroupDetalle detalle(String groupId) {
        ConsumerGroupDescription descripcion = describirExistente(groupId);
        Map<TopicPartition, OffsetAndMetadata> confirmados = offsetsConfirmados(groupId);
        Map<TopicPartition, Long> finales = offsetsFinales(confirmados);

        List<OffsetParticion> offsets = confirmados.entrySet().stream()
                .filter(e -> e.getValue() != null)
                .sorted(Map.Entry.<TopicPartition, OffsetAndMetadata>comparingByKey(POR_PARTICION))
                .map(e -> {
                    long confirmado = e.getValue().offset();
                    long fin = finales.getOrDefault(e.getKey(), confirmado);
                    return new OffsetParticion(e.getKey().topic(), e.getKey().partition(), confirmado, fin,
                            Math.max(0, fin - confirmado));
                })
                .toList();

        List<MiembroDetalle> miembros = descripcion.members().stream()
                .map(ConsumerGroupService::miembro)
                .sorted(Comparator.comparing(MiembroDetalle::consumerId))
                .toList();

        long lagTotal = offsets.stream().mapToLong(OffsetParticion::lag).sum();
        int coordinador = descripcion.coordinator() == null ? -1 : descripcion.coordinator().id();
        return new ConsumerGroupDetalle(groupId, descripcion.groupState().toString(), coordinador, miembros,
                offsets, lagTotal);
    }

    /** Mueve los offsets del grupo en todas las particiones del tópico al inicio o al final. */
    public ConsumerGroupDetalle resetearOffsets(String groupId, ResetOffsetsRequest r) {
        ConsumerGroupDescription descripcion = describirExistente(groupId);
        if (!descripcion.members().isEmpty()) {
            throw new OperacionNoPermitidaException("El consumer group '" + groupId + "' tiene "
                    + descripcion.members().size() + " consumidor(es) activo(s): detén los microservicios "
                    + "que lo usan antes de reiniciar sus offsets");
        }

        TopicDescription topico = esperar(
                admin.describeTopics(List.of(r.topico())).topicNameValues().get(r.topico()), r.topico());
        OffsetSpec destino = r.destino() == DestinoOffset.EARLIEST ? OffsetSpec.earliest() : OffsetSpec.latest();
        Map<TopicPartition, OffsetSpec> consulta = new HashMap<>();
        topico.partitions().forEach(p -> consulta.put(new TopicPartition(r.topico(), p.partition()), destino));

        Map<TopicPartition, ListOffsetsResultInfo> posiciones = esperar(admin.listOffsets(consulta).all(),
                r.topico());
        Map<TopicPartition, OffsetAndMetadata> nuevos = new HashMap<>();
        posiciones.forEach((tp, info) -> nuevos.put(tp, new OffsetAndMetadata(info.offset())));

        esperar(admin.alterConsumerGroupOffsets(groupId, nuevos).all(), groupId);
        log.warn("Offsets del grupo {} en {} movidos a {}: {}", groupId, r.topico(), r.destino(), nuevos);
        return detalle(groupId);
    }

    // ------------------------------------------------------------------- Helpers

    /**
     * describeConsumerGroups no falla con un grupo inexistente en todos los brokers: puede
     * devolverlo en estado Dead y sin offsets. En ese caso se responde 404.
     */
    private ConsumerGroupDescription describirExistente(String groupId) {
        ConsumerGroupDescription descripcion = esperar(
                admin.describeConsumerGroups(List.of(groupId)).describedGroups().get(groupId), groupId);
        if (descripcion.groupState() == GroupState.DEAD && offsetsConfirmados(groupId).isEmpty()) {
            throw new RecursoNoEncontradoException("El consumer group no existe: " + groupId);
        }
        return descripcion;
    }

    private Map<TopicPartition, OffsetAndMetadata> offsetsConfirmados(String groupId) {
        return esperar(admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata(), groupId);
    }

    /** Log-end offset (offset del próximo mensaje a escribir) de cada partición. */
    private Map<TopicPartition, Long> offsetsFinales(Map<TopicPartition, OffsetAndMetadata> confirmados) {
        if (confirmados.isEmpty()) {
            return Map.of();
        }
        Map<TopicPartition, OffsetSpec> consulta = new HashMap<>();
        confirmados.keySet().forEach(tp -> consulta.put(tp, OffsetSpec.latest()));
        Map<TopicPartition, ListOffsetsResultInfo> resultado = esperar(admin.listOffsets(consulta).all(),
                "offsets");
        Map<TopicPartition, Long> finales = new HashMap<>();
        resultado.forEach((tp, info) -> finales.put(tp, info.offset()));
        return finales;
    }

    private static MiembroDetalle miembro(MemberDescription m) {
        List<String> particiones = m.assignment().topicPartitions().stream()
                .sorted(POR_PARTICION)
                .map(tp -> tp.topic() + "-" + tp.partition())
                .toList();
        return new MiembroDetalle(m.consumerId(), m.clientId(), m.host(), particiones);
    }
}
