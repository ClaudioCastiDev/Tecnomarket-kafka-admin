package cl.duoc.pedidos360.kafkaadmin.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Tópicos base de TecnoMarket, declarados como beans {@link NewTopic}.
 * <p>
 * Al arrancar, el {@code KafkaAdmin} de Spring Boot los crea si no existen. Con
 * {@code spring.kafka.admin.modify-topic-configs=true} también actualiza la configuración de los
 * que ya existen (un NewTopic por sí solo no modifica tópicos existentes).
 *
 * <pre>
 *  tecnomarket.pedidos.eventos     3 particiones x 3 réplicas  7 días   (productor: pedidos)
 *  tecnomarket.inventario.eventos  3 particiones x 3 réplicas  24 horas (productor: productos)
 *  ...DLT de cada uno              mismas particiones          14 días  (mensajes con error)
 * </pre>
 *
 * Por qué 3 particiones y 3 réplicas:
 * <ul>
 * <li>3 particiones: hasta 3 consumidores de un mismo grupo procesan en paralelo (uno por
 * partición). El orden se mantiene por key dentro de cada partición.</li>
 * <li>3 réplicas: cada partición tiene una copia en cada broker. Con min.insync.replicas=2 y
 * acks=all, una escritura confirmada está en al menos 2 brokers: se tolera perder 1 broker sin
 * perder datos ni dejar de escribir.</li>
 * </ul>
 * Los DLT deben tener las mismas particiones que su tópico, porque el error handler de los
 * consumidores publica el mensaje fallido en la MISMA partición de origen.
 */
@Configuration
public class KafkaTopicConfig {

    @Bean
    NewTopic pedidosTopic(TecnomarketKafkaProperties props) {
        return topico(props.topics().pedidos());
    }

    @Bean
    NewTopic pedidosDlt(TecnomarketKafkaProperties props) {
        return dlt(props, props.topics().pedidos());
    }

    @Bean
    NewTopic inventarioTopic(TecnomarketKafkaProperties props) {
        return topico(props.topics().inventario());
    }

    @Bean
    NewTopic inventarioDlt(TecnomarketKafkaProperties props) {
        return dlt(props, props.topics().inventario());
    }

    static NewTopic topico(TecnomarketKafkaProperties.Topico t) {
        return TopicBuilder.name(t.nombre())
                .partitions(t.particiones())
                .replicas(t.replicas())
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(t.retentionMs()))
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, t.cleanupPolicy())
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, String.valueOf(t.minInsyncReplicas()))
                .build();
    }

    /** El DLT copia particiones, réplicas y min ISR del original, con su propia retención. */
    static NewTopic dlt(TecnomarketKafkaProperties props, TecnomarketKafkaProperties.Topico t) {
        return TopicBuilder.name(props.nombreDlt(t.nombre()))
                .partitions(t.particiones())
                .replicas(t.replicas())
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(props.dlt().retentionMs()))
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, String.valueOf(t.minInsyncReplicas()))
                .build();
    }
}
