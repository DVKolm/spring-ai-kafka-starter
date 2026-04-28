package com.example.aikafka.observability.autoconfigure;

import com.example.aikafka.observability.metrics.PipelineMetricsRecorder;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

@AutoConfiguration
@ConditionalOnClass({MeterRegistry.class})
@ConditionalOnProperty(prefix = "spring.ai-kafka.observability", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(AiKafkaObservabilityProperties.class)
public class AiKafkaObservabilityAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public PipelineMetricsRecorder pipelineMetricsRecorder(MeterRegistry registry) {
        return new PipelineMetricsRecorder(registry);
    }
}
