package cl.duoc.pedidos360.kafkaadmin.admin.controller;

import cl.duoc.pedidos360.kafkaadmin.admin.dto.ClusterInfo;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.ConfigTopicRequest;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.CrearTopicRequest;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.ParticionesRequest;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.TopicDetalle;
import cl.duoc.pedidos360.kafkaadmin.admin.service.KafkaTopicService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.util.List;

/**
 * API REST del administrador de Kafka: clúster y tópicos (solo grupo admin).
 *
 * <pre>
 *  GET    /api/kafka/cluster                       brokers vivos y controller      200
 *  GET    /api/kafka/topics                        lista los tópicos               200
 *  GET    /api/kafka/topics/{nombre}               detalle (config, leader, ISR)   200 | 404
 *  POST   /api/kafka/topics                        crea un tópico                  201 | 400 | 409
 *  PATCH  /api/kafka/topics/{nombre}/config        modifica configuraciones        204 | 400 | 404 | 409
 *  PATCH  /api/kafka/topics/{nombre}/partitions    aumenta particiones (y su DLT)  204 | 400 | 404 | 409
 *  DELETE /api/kafka/topics/{nombre}               elimina un tópico               204 | 404 | 409
 * </pre>
 * Kafka caído: 503. Kafka sin responder a tiempo: 504.
 */
@RestController
@RequestMapping("/api/kafka")
public class KafkaTopicController {

    private final KafkaTopicService service;

    public KafkaTopicController(KafkaTopicService service) {
        this.service = service;
    }

    @GetMapping("/cluster")
    public ClusterInfo cluster() {
        return service.cluster();
    }

    @GetMapping("/topics")
    public List<String> listar() {
        return service.listar();
    }

    @GetMapping("/topics/{nombre}")
    public TopicDetalle detalle(@PathVariable String nombre) {
        return service.detalle(nombre);
    }

    @PostMapping("/topics")
    public ResponseEntity<Void> crear(@Valid @RequestBody CrearTopicRequest request) {
        service.crear(request);
        return ResponseEntity.created(URI.create("/api/kafka/topics/" + request.nombre())).build();
    }

    @PatchMapping("/topics/{nombre}/config")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void actualizarConfiguracion(@PathVariable String nombre, @Valid @RequestBody ConfigTopicRequest request) {
        service.actualizarConfiguracion(nombre, request);
    }

    @PatchMapping("/topics/{nombre}/partitions")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void aumentarParticiones(@PathVariable String nombre, @Valid @RequestBody ParticionesRequest request) {
        service.aumentarParticiones(nombre, request.total());
    }

    @DeleteMapping("/topics/{nombre}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void eliminar(@PathVariable String nombre) {
        service.eliminar(nombre);
    }
}
