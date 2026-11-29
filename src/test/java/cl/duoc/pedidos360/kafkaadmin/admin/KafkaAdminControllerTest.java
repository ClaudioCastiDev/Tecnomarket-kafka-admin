package cl.duoc.pedidos360.kafkaadmin.admin;

import cl.duoc.pedidos360.kafkaadmin.admin.dto.ConsumerGroupDetalle;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.OffsetParticion;
import cl.duoc.pedidos360.kafkaadmin.admin.error.KafkaNoDisponibleException;
import cl.duoc.pedidos360.kafkaadmin.admin.error.KafkaSinRespuestaException;
import cl.duoc.pedidos360.kafkaadmin.admin.error.OperacionNoPermitidaException;
import cl.duoc.pedidos360.kafkaadmin.admin.error.ParametroInvalidoException;
import cl.duoc.pedidos360.kafkaadmin.admin.error.RecursoNoEncontradoException;
import cl.duoc.pedidos360.kafkaadmin.admin.service.ConsumerGroupService;
import cl.duoc.pedidos360.kafkaadmin.admin.service.KafkaTopicService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Matriz 200 / 201 / 204 / 400 / 401 / 403 / 404 / 409 / 503 / 504 de la API de administración.
 * jwt() simula un token ya validado (se prueba la AUTORIZACIÓN); los servicios van con mock para
 * no necesitar un Kafka real.
 */
@SpringBootTest
@AutoConfigureMockMvc
@TestPropertySource(properties = "spring.kafka.admin.auto-create=false")
class KafkaAdminControllerTest {

    private static final GrantedAuthority ADMIN = new SimpleGrantedAuthority("ROLE_ADMIN");
    private static final GrantedAuthority CLIENTE = new SimpleGrantedAuthority("ROLE_CLIENTE");
    private static final String TOPICO_VALIDO = """
            {"nombre":"lab-prueba","particiones":3,"replicas":3,"retentionMs":3600000,
             "cleanupPolicy":"delete","minInsyncReplicas":2}""";

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private KafkaTopicService topicos;

    @MockitoBean
    private ConsumerGroupService grupos;

    // -------------------------------------------------------------- Seguridad

    @Test
    void sinToken_devuelve401() throws Exception {
        mvc.perform(get("/api/kafka/topics"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.status").value(401));
        verifyNoInteractions(topicos);
    }

    @Test
    void tokenSinRolAdmin_devuelve403() throws Exception {
        mvc.perform(post("/api/kafka/topics").with(jwt().authorities(CLIENTE))
                .contentType(MediaType.APPLICATION_JSON).content(TOPICO_VALIDO))
                .andExpect(status().isForbidden());
        verifyNoInteractions(topicos);
    }

    @Test
    void healthEsPublico() throws Exception {
        mvc.perform(get("/actuator/health")).andExpect(status().isOk());
    }

    // ---------------------------------------------------------------- Tópicos

    @Test
    void admin_listaTopicos200() throws Exception {
        when(topicos.listar()).thenReturn(List.of("tecnomarket.inventario.eventos", "tecnomarket.pedidos.eventos"));

        mvc.perform(get("/api/kafka/topics").with(jwt().authorities(ADMIN)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0]").value("tecnomarket.inventario.eventos"));
    }

    @Test
    void admin_creaTopico201ConLocation() throws Exception {
        mvc.perform(post("/api/kafka/topics").with(jwt().authorities(ADMIN))
                .contentType(MediaType.APPLICATION_JSON).content(TOPICO_VALIDO))
                .andExpect(status().isCreated())
                .andExpect(header().string("Location", "/api/kafka/topics/lab-prueba"));
        verify(topicos).crear(any());
    }

    @Test
    void crearConNombreVacio_devuelve400ConElCampo() throws Exception {
        mvc.perform(post("/api/kafka/topics").with(jwt().authorities(ADMIN))
                .contentType(MediaType.APPLICATION_JSON)
                .content(TOPICO_VALIDO.replace("lab-prueba", "")))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value("Datos inválidos"))
                .andExpect(jsonPath("$.campos.nombre").exists());
        verifyNoInteractions(topicos);
    }

    @Test
    void crearTopicoInterno_devuelve400() throws Exception {
        mvc.perform(post("/api/kafka/topics").with(jwt().authorities(ADMIN))
                .contentType(MediaType.APPLICATION_JSON)
                .content(TOPICO_VALIDO.replace("lab-prueba", "__mio")))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.campos.nombre").exists());
    }

    @Test
    void crearConCleanupPolicyInvalida_devuelve400() throws Exception {
        mvc.perform(post("/api/kafka/topics").with(jwt().authorities(ADMIN))
                .contentType(MediaType.APPLICATION_JSON)
                .content(TOPICO_VALIDO.replace("\"delete\"", "\"borrar\"")))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.campos.cleanupPolicy").exists());
    }

    @Test
    void crearSinMinInsyncReplicas_devuelve400() throws Exception {
        mvc.perform(post("/api/kafka/topics").with(jwt().authorities(ADMIN))
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"nombre\":\"lab-prueba\",\"particiones\":3,\"replicas\":3,"
                        + "\"retentionMs\":3600000,\"cleanupPolicy\":\"delete\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.campos.minInsyncReplicas").exists());
    }

    @Test
    void crearConMasReplicasQueBrokers_devuelve400ConElMotivo() throws Exception {
        doThrow(new ParametroInvalidoException("Se pidieron 3 réplicas, pero hay 2 brokers disponibles"))
                .when(topicos).crear(any());

        mvc.perform(post("/api/kafka/topics").with(jwt().authorities(ADMIN))
                .contentType(MediaType.APPLICATION_JSON).content(TOPICO_VALIDO))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value("Se pidieron 3 réplicas, pero hay 2 brokers disponibles"));
    }

    @Test
    void crearTopicoExistente_devuelve409() throws Exception {
        doThrow(new OperacionNoPermitidaException("El tópico ya existe: lab-prueba")).when(topicos).crear(any());

        mvc.perform(post("/api/kafka/topics").with(jwt().authorities(ADMIN))
                .contentType(MediaType.APPLICATION_JSON).content(TOPICO_VALIDO))
                .andExpect(status().isConflict());
    }

    @Test
    void topicoInexistente_devuelve404() throws Exception {
        when(topicos.detalle("nada")).thenThrow(new RecursoNoEncontradoException("El tópico no existe: nada"));

        mvc.perform(get("/api/kafka/topics/nada").with(jwt().authorities(ADMIN)))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.message").value("El tópico no existe: nada"));
    }

    @Test
    void configSinNingunCampo_devuelve400() throws Exception {
        mvc.perform(patch("/api/kafka/topics/lab-prueba/config").with(jwt().authorities(ADMIN))
                .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(topicos);
    }

    @Test
    void configValida_devuelve204() throws Exception {
        mvc.perform(patch("/api/kafka/topics/lab-prueba/config").with(jwt().authorities(ADMIN))
                .contentType(MediaType.APPLICATION_JSON).content("{\"retentionMs\":7200000}"))
                .andExpect(status().isNoContent());
        verify(topicos).actualizarConfiguracion(eq("lab-prueba"), any());
    }

    @Test
    void aumentarParticiones_devuelve204() throws Exception {
        mvc.perform(patch("/api/kafka/topics/lab-prueba/partitions").with(jwt().authorities(ADMIN))
                .contentType(MediaType.APPLICATION_JSON).content("{\"total\":6}"))
                .andExpect(status().isNoContent());
        verify(topicos).aumentarParticiones("lab-prueba", 6);
    }

    @Test
    void eliminarTopicoBase_devuelve409() throws Exception {
        doThrow(new OperacionNoPermitidaException("No se puede eliminar el tópico 'tecnomarket.pedidos.eventos'"))
                .when(topicos).eliminar("tecnomarket.pedidos.eventos");

        mvc.perform(delete("/api/kafka/topics/tecnomarket.pedidos.eventos").with(jwt().authorities(ADMIN)))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.status").value(409));
    }

    @Test
    void eliminarTopico_devuelve204() throws Exception {
        mvc.perform(delete("/api/kafka/topics/lab-prueba").with(jwt().authorities(ADMIN)))
                .andExpect(status().isNoContent());
        verify(topicos).eliminar("lab-prueba");
    }

    @Test
    void kafkaCaido_devuelve503() throws Exception {
        when(topicos.cluster()).thenThrow(new KafkaNoDisponibleException("No se pudo completar la operación"));

        mvc.perform(get("/api/kafka/cluster").with(jwt().authorities(ADMIN)))
                .andExpect(status().isServiceUnavailable());
    }

    @Test
    void kafkaSinResponder_devuelve504() throws Exception {
        when(topicos.listar()).thenThrow(new KafkaSinRespuestaException("Kafka no respondió a tiempo"));

        mvc.perform(get("/api/kafka/topics").with(jwt().authorities(ADMIN)))
                .andExpect(status().isGatewayTimeout());
    }

    // --------------------------------------------------------- Consumer groups

    @Test
    void detalleDeGrupo_muestraElLag() throws Exception {
        when(grupos.detalle("pedidos-estado")).thenReturn(new ConsumerGroupDetalle("pedidos-estado", "Stable", 1,
                List.of(), List.of(new OffsetParticion("tecnomarket.inventario.eventos", 0, 10, 15, 5)), 5));

        mvc.perform(get("/api/kafka/consumer-groups/pedidos-estado").with(jwt().authorities(ADMIN)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.lagTotal").value(5))
                .andExpect(jsonPath("$.offsets[0].lag").value(5));
    }

    @Test
    void resetConDestinoInvalido_devuelve400() throws Exception {
        mvc.perform(post("/api/kafka/consumer-groups/pedidos-estado/reset-offsets").with(jwt().authorities(ADMIN))
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"topico\":\"tecnomarket.inventario.eventos\",\"destino\":\"AYER\"}"))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(grupos);
    }

    @Test
    void resetConGrupoActivo_devuelve409() throws Exception {
        when(grupos.resetearOffsets(eq("pedidos-estado"), any()))
                .thenThrow(new OperacionNoPermitidaException("El consumer group tiene consumidores activos"));

        mvc.perform(post("/api/kafka/consumer-groups/pedidos-estado/reset-offsets").with(jwt().authorities(ADMIN))
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"topico\":\"tecnomarket.inventario.eventos\",\"destino\":\"EARLIEST\"}"))
                .andExpect(status().isConflict());
    }
}
