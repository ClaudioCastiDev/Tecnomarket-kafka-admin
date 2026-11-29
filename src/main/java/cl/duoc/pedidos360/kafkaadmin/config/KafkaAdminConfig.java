package cl.duoc.pedidos360.kafkaadmin.config;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Map;

/**
 * Cliente de administración de Kafka (mismo enfoque que el ejemplo del curso).
 * <ul>
 * <li>Se conecta a los 3 brokers definidos en {@code spring.kafka.bootstrap-servers}.</li>
 * <li>Timeouts cortos: si Kafka no responde, la API contesta 504 en segundos en vez de
 * dejar la petición HTTP colgada.</li>
 * <li>{@code destroyMethod = "close"}: libera las conexiones al detener la aplicación.</li>
 * </ul>
 * Crear el cliente no abre conexiones; se conecta en la primera operación.
 */
@Configuration
@EnableConfigurationProperties(TecnomarketKafkaProperties.class)
public class KafkaAdminConfig {

    @Bean(destroyMethod = "close")
    AdminClient adminClient(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            @Value("${spring.application.name}") String clientId) {
        return AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                AdminClientConfig.CLIENT_ID_CONFIG, clientId + "-api",
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 10000));
    }
}
