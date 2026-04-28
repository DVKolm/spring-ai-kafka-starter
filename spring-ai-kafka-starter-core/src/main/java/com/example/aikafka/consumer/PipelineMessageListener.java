package com.example.aikafka.consumer;

import com.example.aikafka.idempotency.IdempotencyStrategy;
import com.example.aikafka.pipeline.AiKafkaPipeline;
import com.example.aikafka.pipeline.step.FanOutStep;
import com.example.aikafka.pipeline.step.FilterStep;
import com.example.aikafka.pipeline.step.RouteStep;
import com.example.aikafka.producer.PipelineProducer;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;

/**
 * Core processing engine that drives an {@link AiKafkaPipeline} for each incoming Kafka record.
 *
 * <p>Processing flow per message:
 * <ol>
 *   <li>Dispatch to virtual thread via {@code CompletableFuture.supplyAsync}</li>
 *   <li>Acquire semaphore (back-pressure on concurrent AI calls)</li>
 *   <li>Idempotency check — return cached result on duplicate</li>
 *   <li>Apply filter — drop message if predicate fails</li>
 *   <li>Execute pipeline steps in sequence</li>
 *   <li>Cache result, release semaphore</li>
 *   <li>Route/fan-out result to output topic(s)</li>
 * </ol>
 */
public class PipelineMessageListener {

    private final AiKafkaPipeline pipeline;
    private final PipelineProducer producer;
    private final IdempotencyStrategy idempotencyCache;
    private final Semaphore semaphore;

    public PipelineMessageListener(
            AiKafkaPipeline pipeline,
            PipelineProducer producer,
            IdempotencyStrategy idempotencyCache,
            int maxConcurrentAiCalls) {
        this.pipeline = pipeline;
        this.producer = producer;
        this.idempotencyCache = idempotencyCache;
        this.semaphore = new Semaphore(maxConcurrentAiCalls);
    }

    /**
     * Processes a single Kafka record asynchronously.
     *
     * @param record the incoming consumer record
     * @return a future that completes when the message has been processed and forwarded
     */
    public CompletableFuture<Void> onMessage(ConsumerRecord<String, Object> record) {
        return CompletableFuture
                .supplyAsync(() -> process(record))
                .thenCompose(result -> route(result));
    }

    // --- private helpers ---

    @SuppressWarnings("unchecked")
    private Object process(ConsumerRecord<String, Object> record) {
        try {
            semaphore.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for semaphore", e);
        }

        try {
            String key = IdempotencyStrategy.computeKey(
                    record.topic(), record.partition(), record.offset());

            // Idempotency cache hit
            var cached = idempotencyCache.get(key);
            if (cached.isPresent()) {
                return cached.get();
            }

            Object value = record.value();

            // Apply filter
            FilterStep<Object> filter = (FilterStep<Object>) pipeline.filter();
            if (filter != null) {
                value = filter.execute(value);
                if (value == null) {
                    return null; // filtered out — nothing to forward
                }
            }

            // Execute pipeline steps in sequence
            for (var step : pipeline.steps()) {
                value = step.execute(value);
                if (value == null) {
                    break; // step signalled to drop the message
                }
            }

            // Cache result (including null — signals intentional drop)
            idempotencyCache.put(key, value);
            return value;

        } finally {
            semaphore.release();
        }
    }

    @SuppressWarnings("unchecked")
    private CompletableFuture<Void> route(Object result) {
        if (result == null) {
            return CompletableFuture.completedFuture(null);
        }

        FanOutStep<Object> fanOut = (FanOutStep<Object>) pipeline.fanOut();
        RouteStep<Object> dynamicRoute = (RouteStep<Object>) pipeline.dynamicRoute();

        if (fanOut != null) {
            // Fan-out to computed topics + static output topic (if defined)
            List<String> fanTopics = fanOut.resolveTopics(result);
            CompletableFuture<Void> fanFuture = producer.sendToAll(fanTopics, result);

            if (pipeline.outputTopic() != null) {
                CompletableFuture<Void> mainFuture = producer.send(pipeline.outputTopic(), result);
                return CompletableFuture.allOf(fanFuture, mainFuture);
            }
            return fanFuture;

        } else if (dynamicRoute != null) {
            // Dynamic routing: topic resolved from result
            String topic = dynamicRoute.resolve(result);
            return producer.send(topic, result);

        } else if (pipeline.outputTopic() != null) {
            // Static output topic
            return producer.send(pipeline.outputTopic(), result);
        }

        // No routing configured — message is terminal
        return CompletableFuture.completedFuture(null);
    }
}
