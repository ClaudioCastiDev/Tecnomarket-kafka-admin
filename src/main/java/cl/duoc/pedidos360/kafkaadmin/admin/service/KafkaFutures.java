package cl.duoc.pedidos360.kafkaadmin.admin.service;

import cl.duoc.pedidos360.kafkaadmin.admin.error.KafkaNoDisponibleException;
import cl.duoc.pedidos360.kafkaadmin.admin.error.KafkaSinRespuestaException;
import cl.duoc.pedidos360.kafkaadmin.admin.error.OperacionNoPermitidaException;
import cl.duoc.pedidos360.kafkaadmin.admin.error.ParametroInvalidoException;
import cl.duoc.pedidos360.kafkaadmin.admin.error.RecursoNoEncontradoException;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.PolicyViolationException;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Espera el resultado de una operación del AdminClient y traduce los errores de Kafka a las
 * excepciones de la API (mismo enfoque que el método esperar() del ejemplo del curso).
 * <p>
 * Todas las operaciones del AdminClient son asíncronas (devuelven un {@link KafkaFuture}). La
 * API REST es síncrona, así que se espera con un límite de tiempo: si Kafka no responde, la
 * petición termina con 504 en vez de quedar colgada.
 */
final class KafkaFutures {

    static final long TIMEOUT_SEGUNDOS = 12;

    private KafkaFutures() {
    }

    /**
     * @param recurso nombre del tópico o grupo involucrado, para el mensaje de error
     */
    static <T> T esperar(KafkaFuture<T> futuro, String recurso) {
        try {
            return futuro.get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkaNoDisponibleException("Operación interrumpida");
        } catch (TimeoutException e) {
            throw new KafkaSinRespuestaException("Kafka no respondió a tiempo");
        } catch (ExecutionException e) {
            throw traducir(e.getCause(), recurso);
        }
    }

    /** Error de Kafka -> excepción de la API (y de ahí, código HTTP en AdminExceptionHandler). */
    static RuntimeException traducir(Throwable causa, String recurso) {
        if (causa instanceof TopicExistsException) {
            return new OperacionNoPermitidaException("El tópico ya existe: " + recurso);
        }
        if (causa instanceof UnknownTopicOrPartitionException) {
            return new RecursoNoEncontradoException("El tópico no existe: " + recurso);
        }
        if (causa instanceof GroupIdNotFoundException) {
            return new RecursoNoEncontradoException("El consumer group no existe: " + recurso);
        }
        if (causa instanceof GroupNotEmptyException || causa instanceof UnknownMemberIdException
                || causa instanceof RebalanceInProgressException) {
            return new OperacionNoPermitidaException("El consumer group '" + recurso
                    + "' tiene consumidores activos: deténlos antes de modificar sus offsets");
        }
        if (causa instanceof InvalidReplicationFactorException || causa instanceof InvalidPartitionsException
                || causa instanceof InvalidConfigurationException || causa instanceof InvalidTopicException
                || causa instanceof PolicyViolationException || causa instanceof InvalidRequestException) {
            return new ParametroInvalidoException("Kafka rechazó la operación sobre '" + recurso + "': "
                    + causa.getMessage());
        }
        if (causa instanceof org.apache.kafka.common.errors.TimeoutException) {
            return new KafkaSinRespuestaException("Kafka no respondió a tiempo");
        }
        String detalle = causa == null ? "error desconocido" : causa.getMessage();
        return new KafkaNoDisponibleException("No se pudo completar la operación en Kafka: " + detalle);
    }
}
