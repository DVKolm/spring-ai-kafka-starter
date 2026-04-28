package com.example.aikafka.observability.metrics;

import com.example.aikafka.observability.autoconfigure.AiKafkaObservabilityProperties;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ModelPriceInfoContributorTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();

    @Test
    void registersInputAndOutputGaugesForEachModel() {
        AiKafkaObservabilityProperties properties = buildProperties();

        new ModelPriceInfoContributor(registry, properties);

        Gauge gpt4oInput = registry.find("gen.ai.model.price.info")
                .tag("model", "gpt-4o")
                .tag("price.type", "input")
                .gauge();
        assertThat(gpt4oInput).isNotNull();
        assertThat(gpt4oInput.value()).isEqualTo(0.005);

        Gauge gpt4oOutput = registry.find("gen.ai.model.price.info")
                .tag("model", "gpt-4o")
                .tag("price.type", "output")
                .gauge();
        assertThat(gpt4oOutput).isNotNull();
        assertThat(gpt4oOutput.value()).isEqualTo(0.015);

        Gauge claudeInput = registry.find("gen.ai.model.price.info")
                .tag("model", "claude-sonnet")
                .tag("price.type", "input")
                .gauge();
        assertThat(claudeInput).isNotNull();
        assertThat(claudeInput.value()).isEqualTo(0.003);

        Gauge claudeOutput = registry.find("gen.ai.model.price.info")
                .tag("model", "claude-sonnet")
                .tag("price.type", "output")
                .gauge();
        assertThat(claudeOutput).isNotNull();
        assertThat(claudeOutput.value()).isEqualTo(0.015);
    }

    @Test
    void registersNoGaugesWhenPricesEmpty() {
        AiKafkaObservabilityProperties properties = new AiKafkaObservabilityProperties();

        new ModelPriceInfoContributor(registry, properties);

        assertThat(registry.find("gen.ai.model.price.info").gauges()).isEmpty();
    }

    private AiKafkaObservabilityProperties buildProperties() {
        AiKafkaObservabilityProperties props = new AiKafkaObservabilityProperties();

        AiKafkaObservabilityProperties.Cost.ModelPrice gpt4oPrice = new AiKafkaObservabilityProperties.Cost.ModelPrice();
        gpt4oPrice.setInput(0.005);
        gpt4oPrice.setOutput(0.015);

        AiKafkaObservabilityProperties.Cost.ModelPrice claudePrice = new AiKafkaObservabilityProperties.Cost.ModelPrice();
        claudePrice.setInput(0.003);
        claudePrice.setOutput(0.015);

        props.getCost().getPrices().put("gpt-4o", gpt4oPrice);
        props.getCost().getPrices().put("claude-sonnet", claudePrice);

        return props;
    }
}
