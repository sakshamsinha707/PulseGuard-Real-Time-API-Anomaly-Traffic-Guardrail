package io.pulseguard.telemetry.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public record TelemetryIngestResponse(
        @JsonProperty("status") String status,
        @JsonProperty("event_id") String eventId,
        @JsonProperty("deduplicated") boolean deduplicated,
        @JsonProperty("topic") String topic
) {
}
