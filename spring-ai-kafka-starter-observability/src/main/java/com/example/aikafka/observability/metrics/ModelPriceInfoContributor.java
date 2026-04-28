package com.example.aikafka.observability.metrics;

import com.example.aikafka.observability.autoconfigure.AiKafkaObservabilityProperties;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

public class ModelPriceInfoContributor {

    public ModelPriceInfoContributor(MeterRegistry registry, AiKafkaObservabilityProperties properties) {
        var prices = properties.getCost().getPrices();
        prices.forEach((model, price) -> {
            Gauge.builder("gen.ai.model.price.info", () -> price.getInput())
                    .tag("model", model)
                    .tag("price.type", "input")
                    .description("Price per 1K input tokens")
                    .register(registry);
            Gauge.builder("gen.ai.model.price.info", () -> price.getOutput())
                    .tag("model", model)
                    .tag("price.type", "output")
                    .description("Price per 1K output tokens")
                    .register(registry);
        });
    }
}
