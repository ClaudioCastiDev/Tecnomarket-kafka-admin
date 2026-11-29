package cl.duoc.pedidos360.kafkaadmin.admin.service;

import cl.duoc.pedidos360.kafkaadmin.admin.dto.BrokerInfo;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.ClusterInfo;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.ConfigTopicRequest;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.CrearTopicRequest;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.ParticionDetalle;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.TopicDetalle;
import cl.duoc.pedidos360.kafkaadmin.admin.error.OperacionNoPermitidaException;
import cl.duoc.pedidos360.kafkaadmin.admin.error.ParametroInvalidoException;
import cl.duoc.pedidos360.kafkaadmin.config.TecnomarketKafkaProperties;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static cl.duoc.pedidos360.kafkaadmin.admin.service.KafkaFutures.esperar;

/**
 * Toda la administración de tópicos vive aquí: el controlador solo llama a estos métodos y no
 * conoce el AdminClient de Kafka (mismo criterio que RabbitAdminService).
 *
 * <h2>Reglas de administración</h2>
 * <ul>
 * <li>Los tópicos base de TecnoMarket y sus DLT (application.yml) no se pueden eliminar: 409.</li>
 * <li>Los tópicos internos de Kafka ({@code __consumer_offsets}, ...) no se pueden modificar: 409.</li>
 * </ul>
 *
 * <h2>Validación de coherencia (además de la validación de cada campo en los DTO)</h2>
 * <ul>
 * <li>Réplicas &le; brokers vivos: no se puede tener más copias que brokers.</li>
 * <li>min.insync.replicas &le; réplicas: si no, ningún productor con acks=all podría escribir.</li>
 * <li>Las particiones solo aumentan: Kafka no permite reducirlas.</li>
 * <li>Al aumentar las particiones de un tópico, su DLT aumenta igual: el error handler publica
 * en la misma partición de origen, que debe existir en el DLT.</li>
 * </ul>
 */
@Service
public class KafkaTopicService {

    /** Configuraciones que se muestran en el detalle de un tópico. */
    static final List<String> CONFIGS_VISIBLES = List.of(
            TopicConfig.RETENTION_MS_CONFIG,
            TopicConfig.RETENTION_BYTES_CONFIG,
            TopicConfig.CLEANUP_POLICY_CONFIG,
            TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG);

    private static final String PREFIJO_INTERNO = "__";
    private static final Logger log = LoggerFactory.getLogger(KafkaTopicService.class);

    private final AdminClient admin;
    private final TecnomarketKafkaProperties props;
    private final Set<String> protegidos;

    public KafkaTopicService(AdminClient admin, TecnomarketKafkaProperties props) {
        this.admin = admin;
        this.props = props;
        this.protegidos = props.nombresProtegidos();
    }

    // ------------------------------------------------------------------- Clúster

    public ClusterInfo cluster() {
        DescribeClusterResult resultado = admin.describeCluster();
        Collection<Node> nodos = esperar(resultado.nodes(), "clúster");
        Node controller = esperar(resultado.controller(), "clúster");
        String clusterId = esperar(resultado.clusterId(), "clúster");

        List<BrokerInfo> brokers = nodos.stream()
                .sorted(Comparator.comparingInt(Node::id))
                .map(n -> new BrokerInfo(n.id(), n.host(), n.port(), n.rack()))
                .toList();
        return new ClusterInfo(clusterId, controller == null ? -1 : controller.id(), brokers.size(), brokers);
    }

    // -------------------------------------------------------------------- Tópicos

    /** Nombres de los tópicos, sin los internos de Kafka. */
    public List<String> listar() {
        return esperar(admin.listTopics().names(), "tópicos").stream().sorted().toList();
    }

    public TopicDetalle detalle(String nombre) {
        TopicDescription descripcion = describir(nombre);
        Config config = esperar(admin.describeConfigs(List.of(recurso(nombre))).values().get(recurso(nombre)),
                nombre);

        Map<String, String> configuracion = new LinkedHashMap<>();
        for (String clave : CONFIGS_VISIBLES) {
            ConfigEntry entrada = config.get(clave);
            if (entrada != null) {
                configuracion.put(clave, entrada.value());
            }
        }

        List<ParticionDetalle> particiones = descripcion.partitions().stream()
                .map(p -> new ParticionDetalle(p.partition(),
                        p.leader() == null ? -1 : p.leader().id(),
                        ids(p.replicas()),
                        ids(p.isr())))
                .toList();
        int subReplicadas = (int) descripcion.partitions().stream()
                .filter(p -> p.isr().size() < p.replicas().size())
                .count();

        return new TopicDetalle(nombre, particiones.size(), replicationFactor(descripcion),
                protegidos.contains(nombre), subReplicadas, configuracion, particiones);
    }

    public void crear(CrearTopicRequest r) {
        if (r.minInsyncReplicas() > r.replicas()) {
            throw new ParametroInvalidoException("minInsyncReplicas (" + r.minInsyncReplicas()
                    + ") no puede ser mayor que replicas (" + r.replicas()
                    + "): ningún productor con acks=all podría escribir en el tópico");
        }
        int brokers = brokersVivos();
        if (r.replicas() > brokers) {
            throw new ParametroInvalidoException("Se pidieron " + r.replicas() + " réplicas, pero hay "
                    + brokers + " brokers disponibles: cada réplica debe quedar en un broker distinto");
        }

        NewTopic topico = new NewTopic(r.nombre(), r.particiones(), r.replicas().shortValue())
                .configs(Map.of(
                        TopicConfig.RETENTION_MS_CONFIG, r.retentionMs().toString(),
                        TopicConfig.CLEANUP_POLICY_CONFIG, r.cleanupPolicy(),
                        TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, r.minInsyncReplicas().toString()));
        esperar(admin.createTopics(List.of(topico)).all(), r.nombre());
        log.info("Tópico creado: {} particiones={} replicas={} retentionMs={} cleanupPolicy={} minIsr={}",
                r.nombre(), r.particiones(), r.replicas(), r.retentionMs(), r.cleanupPolicy(),
                r.minInsyncReplicas());
    }

    /** Cambia solo las configuraciones que vienen en la petición (incrementalAlterConfigs). */
    public void actualizarConfiguracion(String nombre, ConfigTopicRequest r) {
        rechazarSiEsInterno(nombre);
        if (!r.isAlgunCambio()) {
            throw new ParametroInvalidoException(
                    "Indica al menos una configuración: retentionMs, cleanupPolicy o minInsyncReplicas");
        }
        TopicDescription descripcion = describir(nombre); // 404 si no existe
        if (r.minInsyncReplicas() != null && r.minInsyncReplicas() > replicationFactor(descripcion)) {
            throw new ParametroInvalidoException("minInsyncReplicas (" + r.minInsyncReplicas()
                    + ") no puede ser mayor que las réplicas del tópico (" + replicationFactor(descripcion) + ")");
        }

        List<AlterConfigOp> operaciones = new ArrayList<>();
        if (r.retentionMs() != null) {
            operaciones.add(set(TopicConfig.RETENTION_MS_CONFIG, r.retentionMs().toString()));
        }
        if (r.cleanupPolicy() != null) {
            operaciones.add(set(TopicConfig.CLEANUP_POLICY_CONFIG, r.cleanupPolicy()));
        }
        if (r.minInsyncReplicas() != null) {
            operaciones.add(set(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, r.minInsyncReplicas().toString()));
        }
        esperar(admin.incrementalAlterConfigs(Map.of(recurso(nombre), operaciones)).all(), nombre);
        log.info("Configuración actualizada en {}: {}", nombre, r);
    }

    /**
     * Aumenta las particiones del tópico (y de su DLT, si existe y tiene menos).
     * <p>
     * Ojo: una key va a la partición hash(key) % particiones. Al cambiar el total, una misma key
     * puede pasar a otra partición: el orden por key solo se garantiza entre los eventos
     * publicados después del cambio.
     */
    public void aumentarParticiones(String nombre, int total) {
        rechazarSiEsInterno(nombre);
        int actuales = describir(nombre).partitions().size();
        if (total <= actuales) {
            throw new ParametroInvalidoException("Kafka no permite reducir ni mantener particiones: el tópico "
                    + nombre + " tiene " + actuales + " y el nuevo total debe ser mayor");
        }

        Map<String, NewPartitions> cambios = new LinkedHashMap<>();
        cambios.put(nombre, NewPartitions.increaseTo(total));

        String dlt = props.nombreDlt(nombre);
        if (!nombre.endsWith(props.dlt().sufijo()) && existe(dlt)
                && describir(dlt).partitions().size() < total) {
            cambios.put(dlt, NewPartitions.increaseTo(total));
        }

        esperar(admin.createPartitions(cambios).all(), nombre);
        log.warn("Particiones aumentadas a {} en {}. Las keys pueden cambiar de partición: el orden por key "
                + "se garantiza solo para los eventos publicados desde ahora", total, cambios.keySet());
    }

    public void eliminar(String nombre) {
        rechazarSiEsInterno(nombre);
        if (protegidos.contains(nombre)) {
            throw new OperacionNoPermitidaException("No se puede eliminar el tópico '" + nombre
                    + "': pertenece a la topología base de TecnoMarket");
        }
        esperar(admin.deleteTopics(List.of(nombre)).all(), nombre); // 404 si no existe
        log.info("Tópico eliminado: {}", nombre);
    }

    // ------------------------------------------------------------------- Helpers

    private TopicDescription describir(String nombre) {
        return esperar(admin.describeTopics(List.of(nombre)).topicNameValues().get(nombre), nombre);
    }

    private boolean existe(String nombre) {
        return esperar(admin.listTopics().names(), nombre).contains(nombre);
    }

    private int brokersVivos() {
        return esperar(admin.describeCluster().nodes(), "clúster").size();
    }

    private void rechazarSiEsInterno(String nombre) {
        if (nombre.startsWith(PREFIJO_INTERNO)) {
            throw new OperacionNoPermitidaException("El tópico '" + nombre
                    + "' es interno de Kafka y no se puede modificar desde la API");
        }
    }

    private static int replicationFactor(TopicDescription descripcion) {
        return descripcion.partitions().isEmpty() ? 0 : descripcion.partitions().get(0).replicas().size();
    }

    private static ConfigResource recurso(String nombre) {
        return new ConfigResource(ConfigResource.Type.TOPIC, nombre);
    }

    private static AlterConfigOp set(String clave, String valor) {
        return new AlterConfigOp(new ConfigEntry(clave, valor), AlterConfigOp.OpType.SET);
    }

    private static List<Integer> ids(List<Node> nodos) {
        return nodos.stream().map(Node::id).toList();
    }
}
