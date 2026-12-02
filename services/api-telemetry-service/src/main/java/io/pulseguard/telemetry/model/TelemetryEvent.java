package io.pulseguard.telemetry.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

public record TelemetryEvent(
        @JsonProperty("event_id")
        @NotBlank(message = "event_id is required")
        @Size(max = 128, message = "event_id must be <= 128 characters")
        String eventId,

        @JsonProperty("tenant_id")
        @NotBlank(message = "tenant_id is required")
        @Size(max = 128, message = "tenant_id must be <= 128 characters")
        String tenantId,

        @JsonProperty("endpoint_group")
        @NotBlank(message = "endpoint_group is required")
        @Size(max = 128, message = "endpoint_group must be <= 128 characters")
        String endpointGroup,

        @JsonProperty("method")
        @NotBlank(message = "method is required")
        @Pattern(regexp = "GET|POST|PUT|DELETE|PATCH|HEAD|OPTIONS",
                message = "method must be one of GET, POST, PUT, DELETE, PATCH, HEAD, OPTIONS")
        String method,

        @JsonProperty("status_code")
        @NotNull(message = "status_code is required")
        @Min(value = 100, message = "status_code must be >= 100")
        @Max(value = 599, message = "status_code must be <= 599")
        Integer statusCode,

        @JsonProperty("latency_ms")
        @NotNull(message = "latency_ms is required")
        @DecimalMin(value = "0.0", message = "latency_ms must be >= 0")
        Double latencyMs,

        @JsonProperty("request_bytes")
        @NotNull(message = "request_bytes is required")
        @Min(value = 0, message = "request_bytes must be >= 0")
        Long requestBytes,

        @JsonProperty("response_bytes")
        @NotNull(message = "response_bytes is required")
        @Min(value = 0, message = "response_bytes must be >= 0")
        Long responseBytes,

        @JsonProperty("timestamp_ms")
        @NotNull(message = "timestamp_ms is required")
        @Min(value = 0, message = "timestamp_ms must be >= 0")
        Long timestampMs
) {
}
