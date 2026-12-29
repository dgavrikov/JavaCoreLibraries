package io.github.dgavrikov.core.config;

import io.github.dgavrikov.core.service.tracing.TraceMicrometer;
import io.github.dgavrikov.core.service.tracing.impl.TraceMicrometerImpl;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.Tracer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class TracingConfiguration {

    @Bean
    public TraceMicrometer spanMicrometer(
            ObservationRegistry observationRegistry,
            Tracer tracer) {
        return new TraceMicrometerImpl(observationRegistry, tracer);
    }
}
