package com.example.aikafka.autoconfigure;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;

class AiKafkaPropertiesTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(TestConfig.class);

    @Test
    void defaultProperties() {
        runner.run(context -> {
            var props = context.getBean(AiKafkaProperties.class);
            assertThat(props.getConsumer().getConcurrency()).isEqualTo(3);
            assertThat(props.getConsumer().getMaxPollRecords()).isEqualTo(3);
            assertThat(props.getConsumer().getMaxPollIntervalMs()).isEqualTo(120_000);
            assertThat(props.getError().getMaxRetries()).isEqualTo(3);
            assertThat(props.getProcessing().getMaxConcurrentAiCalls()).isEqualTo(10);
            assertThat(props.getIdempotency().isEnabled()).isTrue();
            assertThat(props.getIdempotency().getStore()).isEqualTo("in-memory");
        });
    }

    @Test
    void customProperties() {
        runner.withPropertyValues(
                "spring.ai-kafka.consumer.concurrency=6",
                "spring.ai-kafka.error.max-retries=5",
                "spring.ai-kafka.processing.max-concurrent-ai-calls=20",
                "spring.ai-kafka.idempotency.store=redis"
        ).run(context -> {
            var props = context.getBean(AiKafkaProperties.class);
            assertThat(props.getConsumer().getConcurrency()).isEqualTo(6);
            assertThat(props.getError().getMaxRetries()).isEqualTo(5);
            assertThat(props.getProcessing().getMaxConcurrentAiCalls()).isEqualTo(20);
            assertThat(props.getIdempotency().getStore()).isEqualTo("redis");
        });
    }

    @Configuration
    @EnableConfigurationProperties(AiKafkaProperties.class)
    static class TestConfig {}
}
