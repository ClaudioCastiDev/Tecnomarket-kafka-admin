package cl.duoc.pedidos360.kafkaadmin.config;

import cl.duoc.pedidos360.kafkaadmin.KafkaTestProps;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Los tópicos base se declaran con los parámetros del YAML (indicador de la pauta). */
class KafkaTopicConfigTest {

    private final TecnomarketKafkaProperties props = KafkaTestProps.kafka();
    private final KafkaTopicConfig config = new KafkaTopicConfig();

    @Test
    void topicoDePedidos_tieneTresParticionesTresReplicasYSieteDias() {
        NewTopic topico = config.pedidosTopic(props);

        assertThat(topico.name()).isEqualTo(KafkaTestProps.PEDIDOS);
        assertThat(topico.numPartitions()).isEqualTo(3);
        assertThat(topico.replicationFactor()).isEqualTo((short) 3);
        assertThat(topico.configs())
                .containsEntry("retention.ms", "604800000")
                .containsEntry("cleanup.policy", "delete")
                .containsEntry("min.insync.replicas", "2");
    }

    @Test
    void topicoDeInventario_retieneSolo24Horas() {
        NewTopic topico = config.inventarioTopic(props);

        assertThat(topico.name()).isEqualTo(KafkaTestProps.INVENTARIO);
        assertThat(topico.configs()).containsEntry("retention.ms", "86400000");
    }

    @Test
    void dlt_tieneLasMismasParticionesQueSuTopicoYRetencionPropia() {
        NewTopic dlt = config.pedidosDlt(props);

        assertThat(dlt.name()).isEqualTo(KafkaTestProps.PEDIDOS + ".DLT");
        assertThat(dlt.numPartitions()).isEqualTo(config.pedidosTopic(props).numPartitions());
        assertThat(dlt.replicationFactor()).isEqualTo((short) 3);
        assertThat(dlt.configs()).containsEntry("retention.ms", "1209600000");
    }

    @Test
    void protegidos_incluyenTopicosBaseYSusDlt() {
        assertThat(props.nombresProtegidos()).containsExactlyInAnyOrder(
                KafkaTestProps.PEDIDOS, KafkaTestProps.PEDIDOS + ".DLT",
                KafkaTestProps.INVENTARIO, KafkaTestProps.INVENTARIO + ".DLT");
    }
}
