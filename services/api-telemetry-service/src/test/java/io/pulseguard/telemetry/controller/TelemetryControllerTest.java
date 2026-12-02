package io.pulseguard.telemetry.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.pulseguard.telemetry.model.TelemetryIngestResponse;
import io.pulseguard.telemetry.service.TelemetryBackendUnavailableException;
import io.pulseguard.telemetry.service.TelemetryIngestService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(TelemetryController.class)
class TelemetryControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private TelemetryIngestService ingestService;

    @Test
    void returnsAcceptedForUniqueEvent() throws Exception {
        when(ingestService.ingest(any()))
                .thenReturn(new TelemetryIngestResponse("accepted", "evt-1", false, "api.telemetry.v1"));

        String body = """
                {
                  "event_id": "evt-1",
                  "tenant_id": "tenant-1",
                  "endpoint_group": "auth",
                  "method": "POST",
                  "status_code": 200,
                  "latency_ms": 12.4,
                  "request_bytes": 256,
                  "response_bytes": 512,
                  "timestamp_ms": 1700000000000
                }
                """;

        mockMvc.perform(post("/v1/telemetry")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("accepted"))
                .andExpect(jsonPath("$.deduplicated").value(false))
                .andExpect(jsonPath("$.topic").value("api.telemetry.v1"));
    }

    @Test
    void returnsOkForDuplicateEvent() throws Exception {
        when(ingestService.ingest(any()))
                .thenReturn(new TelemetryIngestResponse("duplicate", "evt-1", true, "api.telemetry.v1"));

        String body = """
                {
                  "event_id": "evt-1",
                  "tenant_id": "tenant-1",
                  "endpoint_group": "auth",
                  "method": "POST",
                  "status_code": 200,
                  "latency_ms": 12.4,
                  "request_bytes": 256,
                  "response_bytes": 512,
                  "timestamp_ms": 1700000000000
                }
                """;

        mockMvc.perform(post("/v1/telemetry")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("duplicate"))
                .andExpect(jsonPath("$.deduplicated").value(true));
    }

    @Test
    void returnsBadRequestOnInvalidPayload() throws Exception {
        String invalidBody = """
                {
                  "event_id": "",
                  "tenant_id": "tenant-1",
                  "endpoint_group": "auth",
                  "method": "INVALID",
                  "status_code": 999,
                  "latency_ms": -1,
                  "request_bytes": 256,
                  "response_bytes": 512,
                  "timestamp_ms": 1700000000000
                }
                """;

        mockMvc.perform(post("/v1/telemetry")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(invalidBody))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("validation_failed"));
    }

    @Test
    void returnsServiceUnavailableWhenBackendDown() throws Exception {
        when(ingestService.ingest(any()))
                .thenThrow(new TelemetryBackendUnavailableException("Redis down", new RuntimeException("conn")));

        String body = """
                {
                  "event_id": "evt-2",
                  "tenant_id": "tenant-1",
                  "endpoint_group": "auth",
                  "method": "GET",
                  "status_code": 200,
                  "latency_ms": 5.0,
                  "request_bytes": 0,
                  "response_bytes": 128,
                  "timestamp_ms": 1700000000000
                }
                """;

        mockMvc.perform(post("/v1/telemetry")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("backend_unavailable"));
    }
}
