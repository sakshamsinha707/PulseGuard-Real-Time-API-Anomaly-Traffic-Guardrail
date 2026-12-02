package io.pulseguard.guardrail.controller;

import io.pulseguard.guardrail.model.EvaluateRequest;
import io.pulseguard.guardrail.model.EvaluateResponse;
import io.pulseguard.guardrail.service.GuardrailPolicyService;
import jakarta.validation.Valid;
import java.util.Map;
import java.util.stream.Collectors;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/v1/evaluate")
public class GuardrailController {

    private final GuardrailPolicyService policyService;

    public GuardrailController(GuardrailPolicyService policyService) {
        this.policyService = policyService;
    }

    @PostMapping
    public ResponseEntity<EvaluateResponse> evaluate(@Valid @RequestBody EvaluateRequest request) {
        return ResponseEntity.ok(policyService.evaluate(request));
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
}
