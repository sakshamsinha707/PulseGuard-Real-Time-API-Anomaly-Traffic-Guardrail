package io.pulseguard.guardrail.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

@JsonIgnoreProperties(ignoreUnknown = true)
public record TenantRiskState(
        @JsonProperty("tenant_id") String tenantId,
        @JsonProperty("risk_score") double riskScore,
        @JsonProperty("recon_error") double reconError,
        @JsonProperty("reason_tags") List<String> reasonTags,
        @JsonProperty("model_version") String modelVersion,
        @JsonProperty("updated_at_ms") long updatedAtMs,
        @JsonProperty("window_event_count") int windowEventCount,
        @JsonProperty("error_rate") double errorRate,
        @JsonProperty("rps") double rps
) {
}
