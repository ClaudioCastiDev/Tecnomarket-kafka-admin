package cl.duoc.pedidos360.kafkaadmin.admin.error;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Respuestas de error en JSON con la misma forma que los 401/403 de seguridad y que el
 * administrador de RabbitMQ: {"status":400,"error":"Bad Request","message":"..."}.
 *
 * <table>
 * <tr><th>Excepción</th><th>HTTP</th></tr>
 * <tr><td>Campo inválido (@Valid) o cuerpo ilegible</td><td>400</td></tr>
 * <tr><td>{@link ParametroInvalidoException}: datos incoherentes entre sí o con el clúster</td><td>400</td></tr>
 * <tr><td>{@link RecursoNoEncontradoException}</td><td>404</td></tr>
 * <tr><td>{@link OperacionNoPermitidaException}</td><td>409</td></tr>
 * <tr><td>{@link KafkaNoDisponibleException}</td><td>503</td></tr>
 * <tr><td>{@link KafkaSinRespuestaException}</td><td>504</td></tr>
 * </table>
 */
@RestControllerAdvice
public class AdminExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(AdminExceptionHandler.class);

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<Map<String, Object>> validacion(MethodArgumentNotValidException ex) {
        Map<String, String> campos = new LinkedHashMap<>();
        ex.getBindingResult().getFieldErrors()
                .forEach(f -> campos.putIfAbsent(f.getField(), f.getDefaultMessage()));
        Map<String, Object> cuerpo = cuerpo(HttpStatus.BAD_REQUEST, "Datos inválidos");
        cuerpo.put("campos", campos);
        return ResponseEntity.badRequest().body(cuerpo);
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<Map<String, Object>> cuerpoIlegible(HttpMessageNotReadableException ex) {
        return ResponseEntity.badRequest()
                .body(cuerpo(HttpStatus.BAD_REQUEST, "Cuerpo de la petición ausente o con formato inválido"));
    }

    @ExceptionHandler(ParametroInvalidoException.class)
    public ResponseEntity<Map<String, Object>> parametroInvalido(ParametroInvalidoException ex) {
        return ResponseEntity.badRequest().body(cuerpo(HttpStatus.BAD_REQUEST, ex.getMessage()));
    }

    @ExceptionHandler(RecursoNoEncontradoException.class)
    public ResponseEntity<Map<String, Object>> noEncontrado(RecursoNoEncontradoException ex) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(cuerpo(HttpStatus.NOT_FOUND, ex.getMessage()));
    }

    @ExceptionHandler(OperacionNoPermitidaException.class)
    public ResponseEntity<Map<String, Object>> noPermitida(OperacionNoPermitidaException ex) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(cuerpo(HttpStatus.CONFLICT, ex.getMessage()));
    }

    @ExceptionHandler(KafkaNoDisponibleException.class)
    public ResponseEntity<Map<String, Object>> sinKafka(KafkaNoDisponibleException ex) {
        log.error("Kafka no disponible: {}", ex.getMessage());
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(cuerpo(HttpStatus.SERVICE_UNAVAILABLE, ex.getMessage()));
    }

    @ExceptionHandler(KafkaSinRespuestaException.class)
    public ResponseEntity<Map<String, Object>> sinRespuesta(KafkaSinRespuestaException ex) {
        log.warn("Kafka no respondió a tiempo: {}", ex.getMessage());
        return ResponseEntity.status(HttpStatus.GATEWAY_TIMEOUT)
                .body(cuerpo(HttpStatus.GATEWAY_TIMEOUT, ex.getMessage()));
    }

    private static Map<String, Object> cuerpo(HttpStatus status, String mensaje) {
        Map<String, Object> cuerpo = new LinkedHashMap<>();
        cuerpo.put("status", status.value());
        cuerpo.put("error", status.getReasonPhrase());
        cuerpo.put("message", mensaje);
        return cuerpo;
    }
}
