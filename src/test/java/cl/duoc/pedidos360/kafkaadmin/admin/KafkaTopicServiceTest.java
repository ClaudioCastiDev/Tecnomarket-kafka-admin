package cl.duoc.pedidos360.kafkaadmin.admin;

import cl.duoc.pedidos360.kafkaadmin.KafkaTestProps;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.ConfigTopicRequest;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.CrearTopicRequest;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.TopicDetalle;
import cl.duoc.pedidos360.kafkaadmin.admin.error.OperacionNoPermitidaException;
import cl.duoc.pedidos360.kafkaadmin.admin.error.ParametroInvalidoException;
import cl.duoc.pedidos360.kafkaadmin.admin.error.RecursoNoEncontradoException;
import cl.duoc.pedidos360.kafkaadmin.admin.service.KafkaTopicService;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConfigsResult;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.CreatePartitionsResult;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DeleteTopicsResult;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Reglas de administración y validación de coherencia, con el AdminClient simulado (no se
 * necesita un Kafka real).
 */
class KafkaTopicServiceTest {

    private static final Node B1 = new Node(1, "localhost", 9092);
    private static final Node B2 = new Node(2, "localhost", 9093);
    private static final Node B3 = new Node(3, "localhost", 9094);

    private AdminClient admin;
    private KafkaTopicService service;

    @BeforeEach
    void setUp() {
        admin = mock(AdminClient.class);
        service = new KafkaTopicService(admin, KafkaTestProps.kafka());
    }

    // --------------------------------------------------------------- Crear

    @Test
    void crear_valido_envia3Particiones3ReplicasYSuConfiguracion() {
        brokersVivos(B1, B2, B3);
        CreateTopicsResult resultado = mock(CreateTopicsResult.class);
        when(resultado.all()).thenReturn(ok(null));
        when(admin.createTopics(anyCollection())).thenReturn(resultado);

        service.crear(new CrearTopicRequest("lab-prueba", 3, 3, 3600000L, "delete", 2));

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Collection<NewTopic>> captor = ArgumentCaptor.forClass(Collection.class);
        verify(admin).createTopics(captor.capture());
        NewTopic topico = captor.getValue().iterator().next();
        assertThat(topico.name()).isEqualTo("lab-prueba");
        assertThat(topico.numPartitions()).isEqualTo(3);
        assertThat(topico.replicationFactor()).isEqualTo((short) 3);
        assertThat(topico.configs())
                .containsEntry("retention.ms", "3600000")
                .containsEntry("cleanup.policy", "delete")
                .containsEntry("min.insync.replicas", "2");
    }

    @Test
    void crear_conMasReplicasQueBrokersVivos_es400YNoCrea() {
        brokersVivos(B1, B2); // un broker caído

        ParametroInvalidoException e = assertThrows(ParametroInvalidoException.class,
                () -> service.crear(new CrearTopicRequest("lab-prueba", 3, 3, 3600000L, "delete", 2)));

        assertThat(e.getMessage()).contains("3 réplicas").contains("2 brokers");
        verify(admin, never()).createTopics(anyCollection());
    }

    @Test
    void crear_conMinIsrMayorQueReplicas_es400SinConsultarKafka() {
        assertThrows(ParametroInvalidoException.class,
                () -> service.crear(new CrearTopicRequest("lab-prueba", 3, 1, 3600000L, "delete", 2)));

        verify(admin, never()).describeCluster();
        verify(admin, never()).createTopics(anyCollection());
    }

    // ------------------------------------------------------------- Detalle

    @Test
    void detalle_conBrokerCaido_informaParticionesSubReplicadas() {
        // Partición 0 sana; partición 1 perdió el broker 3 en su ISR.
        topico("lab-prueba",
                new TopicPartitionInfo(0, B1, List.of(B1, B2, B3), List.of(B1, B2, B3)),
                new TopicPartitionInfo(1, B2, List.of(B2, B3, B1), List.of(B2, B1)));
        configuracion("lab-prueba", new ConfigEntry("retention.ms", "3600000"),
                new ConfigEntry("cleanup.policy", "delete"));

        TopicDetalle detalle = service.detalle("lab-prueba");

        assertThat(detalle.particiones()).isEqualTo(2);
        assertThat(detalle.replicationFactor()).isEqualTo(3);
        assertThat(detalle.particionesSubReplicadas()).isEqualTo(1);
        assertThat(detalle.detalleParticiones().get(1).isr()).containsExactly(2, 1);
        assertThat(detalle.configuracion()).containsEntry("retention.ms", "3600000");
        assertThat(detalle.protegido()).isFalse();
    }

    @Test
    void detalle_deTopicoInexistente_es404() {
        DescribeTopicsResult resultado = mock(DescribeTopicsResult.class);
        when(resultado.topicNameValues()).thenReturn(Map.of("nada", falla(new UnknownTopicOrPartitionException("x"))));
        when(admin.describeTopics(List.of("nada"))).thenReturn(resultado);

        assertThrows(RecursoNoEncontradoException.class, () -> service.detalle("nada"));
    }

    // ------------------------------------------------------ Configuración

    @Test
    void actualizarConfig_minIsrMayorQueReplicasDelTopico_es400() {
        topico("lab-prueba", new TopicPartitionInfo(0, B1, List.of(B1, B2), List.of(B1, B2)));

        assertThrows(ParametroInvalidoException.class,
                () -> service.actualizarConfiguracion("lab-prueba", new ConfigTopicRequest(null, null, 3)));
        verify(admin, never()).incrementalAlterConfigs(anyMap());
    }

    @Test
    void actualizarConfig_valida_soloEnviaLoQueCambia() {
        topico("lab-prueba", new TopicPartitionInfo(0, B1, List.of(B1, B2, B3), List.of(B1, B2, B3)));
        AlterConfigsResult resultado = mock(AlterConfigsResult.class);
        when(resultado.all()).thenReturn(ok(null));
        when(admin.incrementalAlterConfigs(anyMap())).thenReturn(resultado);

        service.actualizarConfiguracion("lab-prueba", new ConfigTopicRequest(7200000L, null, null));

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<ConfigResource, Collection<org.apache.kafka.clients.admin.AlterConfigOp>>> captor =
                ArgumentCaptor.forClass(Map.class);
        verify(admin).incrementalAlterConfigs(captor.capture());
        var operaciones = new ArrayList<>(captor.getValue().values().iterator().next());
        assertThat(operaciones).hasSize(1);
        assertThat(operaciones.get(0).configEntry().name()).isEqualTo("retention.ms");
        assertThat(operaciones.get(0).configEntry().value()).isEqualTo("7200000");
    }

    @Test
    void actualizarConfig_deTopicoInterno_es409() {
        assertThrows(OperacionNoPermitidaException.class, () -> service.actualizarConfiguracion(
                "__consumer_offsets", new ConfigTopicRequest(7200000L, null, null)));
    }

    // --------------------------------------------------------- Particiones

    @Test
    void aumentarParticiones_noPermiteReducir() {
        topico("lab-prueba", particiones(3));

        assertThrows(ParametroInvalidoException.class, () -> service.aumentarParticiones("lab-prueba", 3));
        verify(admin, never()).createPartitions(anyMap());
    }

    @Test
    void aumentarParticiones_tambienAumentaElDltDelTopico() {
        topico(KafkaTestProps.PEDIDOS, particiones(3));
        topico(KafkaTestProps.PEDIDOS + ".DLT", particiones(3));
        topicosExistentes(KafkaTestProps.PEDIDOS, KafkaTestProps.PEDIDOS + ".DLT");
        CreatePartitionsResult resultado = mock(CreatePartitionsResult.class);
        when(resultado.all()).thenReturn(ok(null));
        when(admin.createPartitions(anyMap())).thenReturn(resultado);

        service.aumentarParticiones(KafkaTestProps.PEDIDOS, 6);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<String, NewPartitions>> captor = ArgumentCaptor.forClass(Map.class);
        verify(admin).createPartitions(captor.capture());
        assertThat(captor.getValue()).containsOnlyKeys(KafkaTestProps.PEDIDOS, KafkaTestProps.PEDIDOS + ".DLT");
        assertThat(captor.getValue().get(KafkaTestProps.PEDIDOS + ".DLT").totalCount()).isEqualTo(6);
    }

    // ------------------------------------------------------------ Eliminar

    @Test
    void eliminar_topicoBase_es409YNoBorra() {
        assertThrows(OperacionNoPermitidaException.class, () -> service.eliminar(KafkaTestProps.INVENTARIO));
        assertThrows(OperacionNoPermitidaException.class,
                () -> service.eliminar(KafkaTestProps.INVENTARIO + ".DLT"));
        verify(admin, never()).deleteTopics(anyCollection());
    }

    @Test
    void eliminar_topicoInterno_es409() {
        assertThrows(OperacionNoPermitidaException.class, () -> service.eliminar("__consumer_offsets"));
        verify(admin, never()).deleteTopics(anyCollection());
    }

    @Test
    void eliminar_topicoNoProtegido_loBorra() {
        DeleteTopicsResult resultado = mock(DeleteTopicsResult.class);
        when(resultado.all()).thenReturn(ok(null));
        when(admin.deleteTopics(anyCollection())).thenReturn(resultado);

        service.eliminar("lab-prueba");

        verify(admin).deleteTopics(List.of("lab-prueba"));
    }

    // ------------------------------------------------------------- Helpers

    private void brokersVivos(Node... nodos) {
        DescribeClusterResult resultado = mock(DescribeClusterResult.class);
        when(resultado.nodes()).thenReturn(ok(List.of(nodos)));
        when(admin.describeCluster()).thenReturn(resultado);
    }

    private void topico(String nombre, TopicPartitionInfo... particiones) {
        DescribeTopicsResult resultado = mock(DescribeTopicsResult.class);
        when(resultado.topicNameValues())
                .thenReturn(Map.of(nombre, ok(new TopicDescription(nombre, false, List.of(particiones)))));
        when(admin.describeTopics(List.of(nombre))).thenReturn(resultado);
    }

    private void topico(String nombre, List<TopicPartitionInfo> particiones) {
        topico(nombre, particiones.toArray(TopicPartitionInfo[]::new));
    }

    private void topicosExistentes(String... nombres) {
        ListTopicsResult resultado = mock(ListTopicsResult.class);
        when(resultado.names()).thenReturn(ok(Set.of(nombres)));
        when(admin.listTopics()).thenReturn(resultado);
    }

    private void configuracion(String nombre, ConfigEntry... entradas) {
        ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
        DescribeConfigsResult resultado = mock(DescribeConfigsResult.class);
        when(resultado.values()).thenReturn(Map.of(recurso, ok(new Config(List.of(entradas)))));
        when(admin.describeConfigs(List.of(recurso))).thenReturn(resultado);
    }

    private static List<TopicPartitionInfo> particiones(int cantidad) {
        List<TopicPartitionInfo> lista = new ArrayList<>();
        for (int i = 0; i < cantidad; i++) {
            lista.add(new TopicPartitionInfo(i, B1, List.of(B1, B2, B3), List.of(B1, B2, B3)));
        }
        return lista;
    }

    private static <T> KafkaFuture<T> ok(T valor) {
        return KafkaFuture.completedFuture(valor);
    }

    private static <T> KafkaFuture<T> falla(Throwable error) {
        KafkaFutureImpl<T> futuro = new KafkaFutureImpl<>();
        futuro.completeExceptionally(error);
        return futuro;
    }
}
