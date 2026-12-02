package io.pulseguard.telemetry.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.pulseguard.telemetry.config.TelemetryProperties;
import io.pulseguard.telemetry.model.TelemetryEvent;
import io.pulseguard.telemetry.model.TelemetryIngestResponse;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

@ExtendWith(MockitoExtension.class)
class TelemetryIngestServiceTest {

    @Mock
    private IdempotencyStore idempotencyStore;

    @Mock
    private KafkaTemplate<String, TelemetryEvent> kafkaTemplate;

    private SimpleMeterRegistry meterRegistry;
    private TelemetryIngestService service;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        TelemetryProperties props = new TelemetryProperties(
                new TelemetryProperties.KafkaConfig("api.telemetry.v1", 2000),
                new TelemetryProperties.IdempotencyConfig("pulseguard:idemp:", 3600)
        );
        service = new TelemetryIngestService(idempotencyStore, kafkaTemplate, props, meterRegistry);
    }

    @Test
    void ingestPublishesNewEventPartitionedByTenantId() {
        TelemetryEvent event = sampleEvent("evt-100", "tenant-alpha");
        when(idempotencyStore.tryAcquire("evt-100")).thenReturn(true);
        CompletableFuture<SendResult<String, TelemetryEvent>> future =
                CompletableFuture.completedFuture(mock(SendResult.class));
        when(kafkaTemplate.send("api.telemetry.v1", "tenant-alpha", event)).thenReturn(future);

        TelemetryIngestResponse resp = service.ingest(event);

        assertThat(resp.status()).isEqualTo("accepted");
        assertThat(resp.deduplicated()).isFalse();
        assertThat(resp.topic()).isEqualTo("api.telemetry.v1");
        assertThat(meterRegistry.counter("telemetry.events.ingested").count()).isEqualTo(1.0);
        verify(kafkaTemplate).send("api.telemetry.v1", "tenant-alpha", event);
    }

    @Test
    void ingestSkipsKafkaOnDuplicateEventId() {
        TelemetryEvent event = sampleEvent("evt-dup", "tenant-alpha");
        when(idempotencyStore.tryAcquire("evt-dup")).thenReturn(false);

        TelemetryIngestResponse resp = service.ingest(event);

        assertThat(resp.status()).isEqualTo("duplicate");
        assertThat(resp.deduplicated()).isTrue();
        assertThat(meterRegistry.counter("telemetry.events.deduplicated").count()).isEqualTo(1.0);
        verify(kafkaTemplate, never()).send(anyString(), anyString(), any());
    }

    @Test
    void ingestReleasesIdempotencyKeyWhenKafkaFails() {
        TelemetryEvent event = sampleEvent("evt-fail", "tenant-beta");
        when(idempotencyStore.tryAcquire("evt-fail")).thenReturn(true);
        CompletableFuture<SendResult<String, TelemetryEvent>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("Broker down"));
        when(kafkaTemplate.send("api.telemetry.v1", "tenant-beta", event)).thenReturn(failed);

        assertThatThrownBy(() -> service.ingest(event))
                .isInstanceOf(TelemetryBackendUnavailableException.class);

        verify(idempotencyStore).releaseQuietly("evt-fail");
        assertThat(meterRegistry.counter("telemetry.kafka.publish.failures").count()).isEqualTo(1.0);
    }

    private static TelemetryEvent sampleEvent(String eventId, String tenantId) {
        return new TelemetryEvent(
                eventId, tenantId, "orders", "POST", 201, 14.5, 512L, 1024L, 1700000000000L
        );
    }
}
