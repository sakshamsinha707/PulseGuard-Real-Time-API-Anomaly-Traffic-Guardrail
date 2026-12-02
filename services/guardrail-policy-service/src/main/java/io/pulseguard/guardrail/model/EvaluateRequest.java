package io.pulseguard.guardrail.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

public record EvaluateRequest(
        @JsonProperty("tenant_id")
        @NotBlank(message = "tenant_id is required")
        @Size(max = 128)
        String tenantId,

        @JsonProperty("endpoint_group")
        @NotBlank(message = "endpoint_group is required")
        @Size(max = 128)
        String endpointGroup,

        @JsonProperty("method")
        @NotBlank(message = "method is required")
        @Pattern(regexp = "GET|POST|PUT|DELETE|PATCH|HEAD|OPTIONS")
        String method,

        @JsonProperty("status_code")
        @Min(100)
        @Max(599)
        Integer statusCode,

        @JsonProperty("latency_ms")
        @DecimalMin("0.0")
        Double latencyMs,

        @JsonProperty("request_bytes")
        @Min(0)
        Long requestBytes,

        @JsonProperty("timestamp_ms")
        @Min(0)
        Long timestampMs
) {
}
