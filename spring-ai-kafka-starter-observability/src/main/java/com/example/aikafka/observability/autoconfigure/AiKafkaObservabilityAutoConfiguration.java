package com.example.aikafka.observability.autoconfigure;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import io.micrometer.core.instrument.MeterRegistry;

@AutoConfiguration
@ConditionalOnClass({MeterRegistry.class})
@ConditionalOnProperty(prefix = "spring.ai-kafka.observability", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(AiKafkaObservabilityProperties.class)
public class AiKafkaObservabilityAutoConfiguration {
    // Beans will be added in subsequent tasks
}
