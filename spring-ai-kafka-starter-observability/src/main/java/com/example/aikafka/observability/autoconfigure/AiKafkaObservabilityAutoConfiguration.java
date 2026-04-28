package com.example.aikafka.observability.autoconfigure;

import com.example.aikafka.observability.health.AiProviderHealthIndicator;
import com.example.aikafka.observability.health.KafkaHealthIndicator;
import com.example.aikafka.observability.metrics.ModelPriceInfoContributor;
import com.example.aikafka.observability.metrics.PipelineMetricsRecorder;
import com.example.aikafka.observability.tracing.BatchObservationConfigurer;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

import java.time.Duration;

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

    @Bean
    @ConditionalOnMissingBean(name = "kafkaHealthIndicator")
    public KafkaHealthIndicator kafkaHealthIndicator(
            @Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers) {
        return new KafkaHealthIndicator(bootstrapServers, Duration.ofSeconds(5));
    }

    @Bean
    @ConditionalOnMissingBean(name = "aiProviderHealthIndicator")
    @ConditionalOnProperty(prefix = "spring.ai.openai", name = "base-url")
    public AiProviderHealthIndicator aiProviderHealthIndicator(
            @Value("${spring.ai.openai.base-url:https://api.openai.com}") String baseUrl) {
        return new AiProviderHealthIndicator(baseUrl, Duration.ofSeconds(5));
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "spring.ai-kafka.observability.cost", name = "enabled", havingValue = "true", matchIfMissing = true)
    public ModelPriceInfoContributor modelPriceInfoContributor(MeterRegistry registry, AiKafkaObservabilityProperties properties) {
        return new ModelPriceInfoContributor(registry, properties);
    }

    @Bean
    @ConditionalOnMissingBean
    public BatchObservationConfigurer batchObservationConfigurer() {
        return new BatchObservationConfigurer();
    }
}
