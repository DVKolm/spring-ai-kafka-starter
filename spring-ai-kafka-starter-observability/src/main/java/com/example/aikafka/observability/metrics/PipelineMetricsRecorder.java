package com.example.aikafka.observability.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;

public class PipelineMetricsRecorder {

    private final MeterRegistry registry;

    public PipelineMetricsRecorder(MeterRegistry registry) {
        this.registry = registry;
    }

    public void recordPipelineDuration(String pipelineName, Duration duration) {
        Timer.builder("ai.kafka.pipeline.duration")
                .tag("pipeline", pipelineName)
                .register(registry)
                .record(duration);
    }

    public void recordPipelineError(String pipelineName, String errorType) {
        Counter.builder("ai.kafka.pipeline.error")
                .tag("pipeline", pipelineName)
                .tag("error.type", errorType)
                .register(registry)
                .increment();
    }

    public void recordDlqPublished(String pipelineName, String dlqTopic) {
        Counter.builder("ai.kafka.dlq.published")
                .tag("pipeline", pipelineName)
                .tag("topic", dlqTopic)
                .register(registry)
                .increment();
    }

    public void recordRetryAttempt(String pipelineName, int attempt) {
        Counter.builder("ai.kafka.retry.attempts")
                .tag("pipeline", pipelineName)
                .tag("attempt", String.valueOf(attempt))
                .register(registry)
                .increment();
    }

    public void recordIdempotencyCacheHit(String pipelineName) {
        Counter.builder("ai.kafka.idempotency.cache.hit")
                .tag("pipeline", pipelineName)
                .register(registry)
                .increment();
    }
}
