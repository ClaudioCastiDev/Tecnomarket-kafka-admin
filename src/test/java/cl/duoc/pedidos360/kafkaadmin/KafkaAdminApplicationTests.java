package cl.duoc.pedidos360.kafkaadmin;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

/**
 * El contexto arranca sin necesitar un Kafka real: el AdminClient no se conecta hasta la
 * primera operación, y se desactiva la creación automática de tópicos al iniciar.
 */
@SpringBootTest
@TestPropertySource(properties = "spring.kafka.admin.auto-create=false")
class KafkaAdminApplicationTests {

    @Test
    void contextLoads() {
    }
}
