package io.pulseguard.guardrail.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.pulseguard.guardrail.model.EvaluateResponse;
import io.pulseguard.guardrail.model.EvaluateResponse.Decision;
import io.pulseguard.guardrail.service.GuardrailPolicyService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(GuardrailController.class)
class GuardrailControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private GuardrailPolicyService policyService;

    @Test
    void returnsDecisionPayload() throws Exception {
        when(policyService.evaluate(any())).thenReturn(
                new EvaluateResponse(Decision.ALLOW, 0.08, "ML_AND_RULES", "pg-transformer-v1.0.0", "NORMAL")
        );

        String body = """
                {
                  "tenant_id": "tenant-1",
                  "endpoint_group": "orders",
                  "method": "GET"
                }
                """;

        mockMvc.perform(post("/v1/evaluate")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.decision").value("ALLOW"))
                .andExpect(jsonPath("$.risk_score").value(0.08))
                .andExpect(jsonPath("$.source").value("ML_AND_RULES"))
                .andExpect(jsonPath("$.model_version").value("pg-transformer-v1.0.0"))
                .andExpect(jsonPath("$.reason").value("NORMAL"));
    }

    @Test
    void returnsBadRequestOnInvalidMethod() throws Exception {
        String body = """
                {
                  "tenant_id": "tenant-1",
                  "endpoint_group": "orders",
                  "method": "BOGUS"
                }
                """;

        mockMvc.perform(post("/v1/evaluate")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("validation_failed"));
    }
}
