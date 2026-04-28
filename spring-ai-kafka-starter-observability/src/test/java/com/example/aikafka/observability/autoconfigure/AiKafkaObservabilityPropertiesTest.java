package com.example.aikafka.observability.autoconfigure;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

class AiKafkaObservabilityPropertiesTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withUserConfiguration(TestConfig.class);

    @Test
    void defaultEnabledIsTrue() {
        contextRunner.run(ctx -> {
            var props = ctx.getBean(AiKafkaObservabilityProperties.class);
            assertThat(props.isEnabled()).isTrue();
        });
    }

    @Test
    void defaultLogPromptsIsFalse() {
        contextRunner.run(ctx -> {
            var props = ctx.getBean(AiKafkaObservabilityProperties.class);
            assertThat(props.isLogPrompts()).isFalse();
        });
    }

    @Test
    void defaultLogCompletionsIsFalse() {
        contextRunner.run(ctx -> {
            var props = ctx.getBean(AiKafkaObservabilityProperties.class);
            assertThat(props.isLogCompletions()).isFalse();
        });
    }

    @Test
    void defaultCostEnabledIsTrue() {
        contextRunner.run(ctx -> {
            var props = ctx.getBean(AiKafkaObservabilityProperties.class);
            assertThat(props.getCost().isEnabled()).isTrue();
        });
    }

    @Test
    void customPropertiesBindCorrectly() {
        contextRunner
                .withPropertyValues(
                        "spring.ai-kafka.observability.enabled=false",
                        "spring.ai-kafka.observability.log-prompts=true",
                        "spring.ai-kafka.observability.log-completions=true",
                        "spring.ai-kafka.observability.cost.enabled=false",
                        "spring.ai-kafka.observability.cost.prices.gpt-4o.input=0.005",
                        "spring.ai-kafka.observability.cost.prices.gpt-4o.output=0.015"
                )
                .run(ctx -> {
                    var props = ctx.getBean(AiKafkaObservabilityProperties.class);
                    assertThat(props.isEnabled()).isFalse();
                    assertThat(props.isLogPrompts()).isTrue();
                    assertThat(props.isLogCompletions()).isTrue();
                    assertThat(props.getCost().isEnabled()).isFalse();
                    assertThat(props.getCost().getPrices()).containsKey("gpt-4o");
                    assertThat(props.getCost().getPrices().get("gpt-4o").getInput()).isEqualTo(0.005);
                    assertThat(props.getCost().getPrices().get("gpt-4o").getOutput()).isEqualTo(0.015);
                });
    }

    @EnableConfigurationProperties(AiKafkaObservabilityProperties.class)
    static class TestConfig {
    }
}
