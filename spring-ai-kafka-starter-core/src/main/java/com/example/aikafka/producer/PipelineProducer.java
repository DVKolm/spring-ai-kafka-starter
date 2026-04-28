package com.example.aikafka.producer;

import org.springframework.kafka.core.KafkaTemplate;

import java.util.List;
import java.util.concurrent.CompletableFuture;

public class PipelineProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public PipelineProducer(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public CompletableFuture<Void> send(String topic, Object message) {
        return kafkaTemplate.send(topic, message)
                .thenApply(result -> null);
    }

    public CompletableFuture<Void> sendToAll(List<String> topics, Object message) {
        CompletableFuture<?>[] futures = topics.stream()
                .map(topic -> send(topic, message))
                .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(futures);
    }
}
