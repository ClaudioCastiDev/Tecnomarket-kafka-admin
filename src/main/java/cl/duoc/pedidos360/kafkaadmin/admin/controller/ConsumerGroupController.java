package cl.duoc.pedidos360.kafkaadmin.admin.controller;

import cl.duoc.pedidos360.kafkaadmin.admin.dto.ConsumerGroupDetalle;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.ConsumerGroupResumen;
import cl.duoc.pedidos360.kafkaadmin.admin.dto.ResetOffsetsRequest;
import cl.duoc.pedidos360.kafkaadmin.admin.service.ConsumerGroupService;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * API REST de consumer groups (solo grupo admin).
 *
 * <pre>
 *  GET  /api/kafka/consumer-groups                       lista grupos y su estado              200
 *  GET  /api/kafka/consumer-groups/{id}                  miembros, offsets y lag por partición 200 | 404
 *  POST /api/kafka/consumer-groups/{id}/reset-offsets    mueve offsets a EARLIEST o LATEST     200 | 400 | 404 | 409
 * </pre>
 */
@RestController
@RequestMapping("/api/kafka/consumer-groups")
public class ConsumerGroupController {

    private final ConsumerGroupService service;

    public ConsumerGroupController(ConsumerGroupService service) {
        this.service = service;
    }

    @GetMapping
    public List<ConsumerGroupResumen> listar() {
        return service.listar();
    }

    @GetMapping("/{groupId}")
    public ConsumerGroupDetalle detalle(@PathVariable String groupId) {
        return service.detalle(groupId);
    }

    @PostMapping("/{groupId}/reset-offsets")
    public ConsumerGroupDetalle resetearOffsets(@PathVariable String groupId,
            @Valid @RequestBody ResetOffsetsRequest request) {
        return service.resetearOffsets(groupId, request);
    }
}
