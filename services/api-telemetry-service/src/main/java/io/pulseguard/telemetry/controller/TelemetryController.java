package io.pulseguard.telemetry.controller;

import io.pulseguard.telemetry.model.TelemetryEvent;
import io.pulseguard.telemetry.model.TelemetryIngestResponse;
import io.pulseguard.telemetry.service.TelemetryBackendUnavailableException;
import io.pulseguard.telemetry.service.TelemetryIngestService;
import jakarta.validation.Valid;
import java.util.Map;
import java.util.stream.Collectors;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/v1/telemetry")
public class TelemetryController {

    private final TelemetryIngestService ingestService;

    public TelemetryController(TelemetryIngestService ingestService) {
        this.ingestService = ingestService;
    }

    @PostMapping
    public ResponseEntity<TelemetryIngestResponse> ingest(@Valid @RequestBody TelemetryEvent event) {
        TelemetryIngestResponse response = ingestService.ingest(event);
        HttpStatus status = response.deduplicated() ? HttpStatus.OK : HttpStatus.ACCEPTED;
        return ResponseEntity.status(status).body(response);
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<Map<String, Object>> handleValidation(MethodArgumentNotValidException ex) {
        Map<String, String> fieldErrors = ex.getBindingResult().getFieldErrors().stream()
                .collect(Collectors.toMap(
                        FieldError::getField,
                        fe -> fe.getDefaultMessage() == null ? "invalid" : fe.getDefaultMessage(),
                        (a, b) -> a
                ));
        return ResponseEntity.badRequest().body(Map.of(
                "error", "validation_failed",
                "details", fieldErrors
        ));
    }

    @ExceptionHandler(TelemetryBackendUnavailableException.class)
    public ResponseEntity<Map<String, Object>> handleBackendUnavailable(TelemetryBackendUnavailableException ex) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(Map.of(
                "error", "backend_unavailable",
                "message", ex.getMessage()
        ));
    }
}
