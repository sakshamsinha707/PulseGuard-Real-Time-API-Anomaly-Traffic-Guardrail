package io.pulseguard.guardrail;

import io.pulseguard.guardrail.config.GuardrailProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(GuardrailProperties.class)
public class GuardrailPolicyApplication {

    public static void main(String[] args) {
        SpringApplication.run(GuardrailPolicyApplication.class, args);
    }
}
