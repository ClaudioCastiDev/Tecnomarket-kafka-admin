package cl.duoc.pedidos360.kafkaadmin.admin;

import cl.duoc.pedidos360.kafkaadmin.admin.error.KafkaNoDisponibleException;
import cl.duoc.pedidos360.kafkaadmin.admin.error.KafkaSinRespuestaException;
import cl.duoc.pedidos360.kafkaadmin.admin.error.OperacionNoPermitidaException;
import cl.duoc.pedidos360.kafkaadmin.admin.error.ParametroInvalidoException;
import cl.duoc.pedidos360.kafkaadmin.admin.error.RecursoNoEncontradoException;
import cl.duoc.pedidos360.kafkaadmin.admin.service.KafkaTopicService;
import cl.duoc.pedidos360.kafkaadmin.KafkaTestProps;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Cada error de Kafka se traduce a la excepción (y al código HTTP) que corresponde. */
class KafkaFuturesTest {

    static Stream<Arguments> errores() {
        return Stream.of(
                Arguments.of(new TopicExistsException("x"), OperacionNoPermitidaException.class),
                Arguments.of(new UnknownTopicOrPartitionException("x"), RecursoNoEncontradoException.class),
                Arguments.of(new InvalidReplicationFactorException("x"), ParametroInvalidoException.class),
                Arguments.of(new TimeoutException("x"), KafkaSinRespuestaException.class),
                Arguments.of(new IllegalStateException("x"), KafkaNoDisponibleException.class));
    }

    @ParameterizedTest
    @MethodSource("errores")
    void traduceElErrorDeKafka(Throwable errorKafka, Class<? extends RuntimeException> esperada) {
        AdminClient admin = mock(AdminClient.class);
        ListTopicsResult resultado = mock(ListTopicsResult.class);
        when(resultado.names()).thenReturn(falla(errorKafka));
        when(admin.listTopics()).thenReturn(resultado);
        KafkaTopicService service = new KafkaTopicService(admin, KafkaTestProps.kafka());

        assertThrows(esperada, service::listar);
    }

    private static KafkaFuture<Set<String>> falla(Throwable error) {
        KafkaFutureImpl<Set<String>> futuro = new KafkaFutureImpl<>();
        futuro.completeExceptionally(error);
        return futuro;
    }
}
