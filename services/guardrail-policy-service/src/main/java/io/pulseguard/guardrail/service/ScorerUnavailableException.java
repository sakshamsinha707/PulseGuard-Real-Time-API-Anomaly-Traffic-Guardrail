package io.pulseguard.guardrail.service;

public class ScorerUnavailableException extends RuntimeException {

    public ScorerUnavailableException(String message) {
        super(message);
    }

    public ScorerUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
