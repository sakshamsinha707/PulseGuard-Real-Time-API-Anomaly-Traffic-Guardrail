package io.pulseguard.telemetry.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.pulseguard.telemetry.config.TelemetryProperties;
import io.pulseguard.telemetry.model.TelemetryEvent;
import io.pulseguard.telemetry.model.TelemetryIngestResponse;
import java.util.concurrent.TimeUnit;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class TelemetryIngestService {

    private final IdempotencyStore idempotencyStore;
    private final KafkaTemplate<String, TelemetryEvent> kafkaTemplate;
    private final String topic;
    private final long sendTimeoutMs;
    private final Counter ingestedCounter;
    private final Counter deduplicatedCounter;
    private final Counter kafkaFailureCounter;
    private final Timer ingestTimer;

    public TelemetryIngestService(
            IdempotencyStore idempotencyStore,
            KafkaTemplate<String, TelemetryEvent> kafkaTemplate,
            TelemetryProperties properties,
            MeterRegistry meterRegistry
    ) {
        this.idempotencyStore = idempotencyStore;
        this.kafkaTemplate = kafkaTemplate;
        this.topic = properties.kafka().topic();
        this.sendTimeoutMs = properties.kafka().sendTimeoutMs();

        this.ingestedCounter = Counter.builder("telemetry.events.ingested")
                .description("Count of unique telemetry events published to Kafka")
                .register(meterRegistry);
        this.deduplicatedCounter = Counter.builder("telemetry.events.deduplicated")
                .description("Count of duplicate telemetry events skipped via Redis idempotency")
                .register(meterRegistry);
        this.kafkaFailureCounter = Counter.builder("telemetry.kafka.publish.failures")
                .description("Count of failed Kafka publish attempts")
                .register(meterRegistry);
        this.ingestTimer = Timer.builder("telemetry.ingest.latency")
                .description("End-to-end telemetry ingestion latency")
                .publishPercentileHistogram()
                .register(meterRegistry);
    }

    public TelemetryIngestResponse ingest(TelemetryEvent event) {
        return ingestTimer.record(() -> doIngest(event));
    }

    private TelemetryIngestResponse doIngest(TelemetryEvent event) {
        boolean firstSeen = idempotencyStore.tryAcquire(event.eventId());
        if (!firstSeen) {
            deduplicatedCounter.increment();
            return new TelemetryIngestResponse("duplicate", event.eventId(), true, topic);
        }

        try {
            kafkaTemplate.send(topic, event.tenantId(), event)
                    .get(sendTimeoutMs, TimeUnit.MILLISECONDS);
            ingestedCounter.increment();
            return new TelemetryIngestResponse("accepted", event.eventId(), false, topic);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            kafkaFailureCounter.increment();
            idempotencyStore.releaseQuietly(event.eventId());
            throw new TelemetryBackendUnavailableException("Interrupted while publishing to Kafka", ex);
        } catch (Exception ex) {
            kafkaFailureCounter.increment();
            idempotencyStore.releaseQuietly(event.eventId());
            throw new TelemetryBackendUnavailableException("Failed to publish telemetry event to Kafka", ex);
        }
    }
}
