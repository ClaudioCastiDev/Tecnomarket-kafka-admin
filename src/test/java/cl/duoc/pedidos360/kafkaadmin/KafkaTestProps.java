package cl.duoc.pedidos360.kafkaadmin;

import cl.duoc.pedidos360.kafkaadmin.config.TecnomarketKafkaProperties;
import cl.duoc.pedidos360.kafkaadmin.config.TecnomarketKafkaProperties.Topico;

/** Propiedades de Kafka de ejemplo para tests unitarios (sin levantar Spring). */
public final class KafkaTestProps {

    public static final String PEDIDOS = "tecnomarket.pedidos.eventos";
    public static final String INVENTARIO = "tecnomarket.inventario.eventos";

    private KafkaTestProps() {
    }

    public static TecnomarketKafkaProperties kafka() {
        return new TecnomarketKafkaProperties(
                new TecnomarketKafkaProperties.Topics(
                        new Topico(PEDIDOS, 3, 3, 604800000L, "delete", 2),
                        new Topico(INVENTARIO, 3, 3, 86400000L, "delete", 2)),
                new TecnomarketKafkaProperties.Dlt(".DLT", 1209600000L));
    }
}
