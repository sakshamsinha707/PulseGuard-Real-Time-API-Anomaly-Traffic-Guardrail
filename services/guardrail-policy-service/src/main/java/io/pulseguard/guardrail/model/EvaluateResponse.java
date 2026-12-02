package io.pulseguard.guardrail.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public record EvaluateResponse(
        @JsonProperty("decision") Decision decision,
        @JsonProperty("risk_score") double riskScore,
        @JsonProperty("source") String source,
        @JsonProperty("model_version") String modelVersion,
        @JsonProperty("reason") String reason
) {
    public enum Decision {
        ALLOW,
        THROTTLE,
        BLOCK
    }
}
