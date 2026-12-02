package io.pulseguard.telemetry;

import io.pulseguard.telemetry.config.TelemetryProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(TelemetryProperties.class)
public class ApiTelemetryApplication {

    public static void main(String[] args) {
        SpringApplication.run(ApiTelemetryApplication.class, args);
    }
}
