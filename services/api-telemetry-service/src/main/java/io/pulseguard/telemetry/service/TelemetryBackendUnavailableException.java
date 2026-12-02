package io.pulseguard.telemetry.service;

public class TelemetryBackendUnavailableException extends RuntimeException {

    public TelemetryBackendUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
