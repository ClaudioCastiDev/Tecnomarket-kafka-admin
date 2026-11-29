package cl.duoc.pedidos360.kafkaadmin.admin;

import cl.duoc.pedidos360.kafkaadmin.admin.dto.ConsumerGroupDetalle;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.ConsumerGroupResumen;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.DestinoOffset;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.ResetOffsetsRequest;
import cl.duoc.pedidos360.kafkaadmin.admin.error.OperacionNoPermitidaException;
import cl.duoc.pedidos360.kafkaadmin.admin.error.RecursoNoEncontradoException;
import cl.duoc.pedidos360.kafkaadmin.admin.service.ConsumerGroupService;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListGroupsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.MemberAssignment;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Lag, consumer groups y reinicio de offsets, con el AdminClient simulado. */
class ConsumerGroupServiceTest {

    private static final String GRUPO = "pedidos-estado";
    private static final String TOPICO = "tecnomarket.inventario.eventos";
    private static final TopicPartition P0 = new TopicPartition(TOPICO, 0);
    private static final TopicPartition P1 = new TopicPartition(TOPICO, 1);
    private static final Node B1 = new Node(1, "localhost", 9092);

    private AdminClient admin;
    private ConsumerGroupService service;

    @BeforeEach
    void setUp() {
        admin = mock(AdminClient.class);
        service = new ConsumerGroupService(admin);
    }

    @Test
    void listar_soloIncluyeConsumerGroups() {
        GroupListing consumidor = grupoListado("mensajeria-analitica", "consumer", GroupState.STABLE);
        GroupListing connect = grupoListado("connect-cluster", "connect", GroupState.STABLE);
        ListGroupsResult resultado = mock(ListGroupsResult.class);
        when(resultado.all()).thenReturn(ok(List.of(connect, consumidor)));
        when(admin.listGroups()).thenReturn(resultado);

        List<ConsumerGroupResumen> grupos = service.listar();

        assertThat(grupos).extracting(ConsumerGroupResumen::groupId).containsExactly("mensajeria-analitica");
    }

    @Test
    void detalle_calculaElLagPorParticionYElTotal() {
        grupo(GroupState.STABLE, miembro("consumer-1", Set.of(P0, P1)));
        confirmados(Map.of(P0, new OffsetAndMetadata(10), P1, new OffsetAndMetadata(4)));
        finales(Map.of(P0, info(15), P1, info(4)));

        ConsumerGroupDetalle detalle = service.detalle(GRUPO);

        assertThat(detalle.estado()).isEqualTo(GroupState.STABLE.toString());
        assertThat(detalle.offsets()).hasSize(2);
        assertThat(detalle.offsets().get(0).particion()).isEqualTo(0);
        assertThat(detalle.offsets().get(0).lag()).isEqualTo(5);
        assertThat(detalle.offsets().get(1).lag()).isZero();
        assertThat(detalle.lagTotal()).isEqualTo(5);
        assertThat(detalle.miembros().get(0).particiones())
                .containsExactly(TOPICO + "-0", TOPICO + "-1");
    }

    @Test
    void detalle_grupoInexistente_es404() {
        grupo(GroupState.DEAD);
        confirmados(Map.of());

        assertThrows(RecursoNoEncontradoException.class, () -> service.detalle("no-existe"));
    }

    @Test
    void reset_conConsumidoresActivos_es409YNoMueveOffsets() {
        grupo(GroupState.STABLE, miembro("consumer-1", Set.of(P0)));
        confirmados(Map.of(P0, new OffsetAndMetadata(10)));

        assertThrows(OperacionNoPermitidaException.class,
                () -> service.resetearOffsets(GRUPO, new ResetOffsetsRequest(TOPICO, DestinoOffset.EARLIEST)));
        verify(admin, never()).alterConsumerGroupOffsets(anyString(), anyMap());
    }

    @Test
    void reset_aEarliest_conGrupoDetenido_mueveTodasLasParticionesAlInicio() {
        grupo(GroupState.EMPTY);
        confirmados(Map.of(P0, new OffsetAndMetadata(10), P1, new OffsetAndMetadata(8)));
        DescribeTopicsResult topico = mock(DescribeTopicsResult.class);
        when(topico.topicNameValues()).thenReturn(Map.of(TOPICO, ok(new TopicDescription(TOPICO, false, List.of(
                new TopicPartitionInfo(0, B1, List.of(B1), List.of(B1)),
                new TopicPartitionInfo(1, B1, List.of(B1), List.of(B1)))))));
        when(admin.describeTopics(List.of(TOPICO))).thenReturn(topico);
        finales(Map.of(P0, info(0), P1, info(0)));
        AlterConsumerGroupOffsetsResult alterado = mock(AlterConsumerGroupOffsetsResult.class);
        when(alterado.all()).thenReturn(ok(null));
        when(admin.alterConsumerGroupOffsets(eq(GRUPO), anyMap())).thenReturn(alterado);

        service.resetearOffsets(GRUPO, new ResetOffsetsRequest(TOPICO, DestinoOffset.EARLIEST));

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<TopicPartition, OffsetAndMetadata>> captor = ArgumentCaptor.forClass(Map.class);
        verify(admin).alterConsumerGroupOffsets(eq(GRUPO), captor.capture());
        assertThat(captor.getValue()).containsOnlyKeys(P0, P1);
        assertThat(captor.getValue().get(P0).offset()).isZero();
    }

    // ------------------------------------------------------------- Helpers

    private void grupo(GroupState estado, MemberDescription... miembros) {
        ConsumerGroupDescription descripcion = mock(ConsumerGroupDescription.class);
        when(descripcion.groupState()).thenReturn(estado);
        when(descripcion.members()).thenReturn(List.of(miembros));
        when(descripcion.coordinator()).thenReturn(B1);
        DescribeConsumerGroupsResult resultado = mock(DescribeConsumerGroupsResult.class);
        when(resultado.describedGroups()).thenReturn(Map.of(GRUPO, ok(descripcion), "no-existe", ok(descripcion)));
        when(admin.describeConsumerGroups(anyCollectionOf())).thenReturn(resultado);
    }

    private void confirmados(Map<TopicPartition, OffsetAndMetadata> offsets) {
        ListConsumerGroupOffsetsResult resultado = mock(ListConsumerGroupOffsetsResult.class);
        when(resultado.partitionsToOffsetAndMetadata()).thenReturn(ok(offsets));
        when(admin.listConsumerGroupOffsets(anyString())).thenReturn(resultado);
    }

    private void finales(Map<TopicPartition, ListOffsetsResultInfo> offsets) {
        ListOffsetsResult resultado = mock(ListOffsetsResult.class);
        when(resultado.all()).thenReturn(ok(offsets));
        when(admin.listOffsets(anyMap())).thenReturn(resultado);
    }

    private static MemberDescription miembro(String id, Set<TopicPartition> asignadas) {
        MemberDescription miembro = mock(MemberDescription.class);
        when(miembro.consumerId()).thenReturn(id);
        when(miembro.clientId()).thenReturn("pedidos-backend");
        when(miembro.host()).thenReturn("/127.0.0.1");
        when(miembro.assignment()).thenReturn(new MemberAssignment(asignadas));
        return miembro;
    }

    private static GroupListing grupoListado(String id, String protocolo, GroupState estado) {
        GroupListing listado = mock(GroupListing.class);
        when(listado.groupId()).thenReturn(id);
        when(listado.protocol()).thenReturn(protocolo);
        when(listado.isSimpleConsumerGroup()).thenReturn(false);
        when(listado.groupState()).thenReturn(Optional.of(estado));
        return listado;
    }

    private static ListOffsetsResultInfo info(long offset) {
        return new ListOffsetsResultInfo(offset, -1L, Optional.empty());
    }

    @SuppressWarnings("unchecked")
    private static java.util.Collection<String> anyCollectionOf() {
        return org.mockito.ArgumentMatchers.anyCollection();
    }

    private static <T> KafkaFuture<T> ok(T valor) {
        return KafkaFuture.completedFuture(valor);
    }
}
