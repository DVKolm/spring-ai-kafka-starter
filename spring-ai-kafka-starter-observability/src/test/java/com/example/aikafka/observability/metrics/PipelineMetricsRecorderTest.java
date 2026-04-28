package com.example.aikafka.observability.metrics;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import static org.assertj.core.api.Assertions.assertThat;

class PipelineMetricsRecorderTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final PipelineMetricsRecorder recorder = new PipelineMetricsRecorder(registry);

    @Test
    void recordsPipelineDuration() {
        recorder.recordPipelineDuration("classify", Duration.ofMillis(1500));
        var timer = registry.find("ai.kafka.pipeline.duration").tag("pipeline", "classify").timer();
        assertThat(timer).isNotNull();
        assertThat(timer.count()).isEqualTo(1);
        assertThat(timer.totalTime(java.util.concurrent.TimeUnit.MILLISECONDS)).isCloseTo(1500, org.assertj.core.data.Offset.offset(10.0));
    }

    @Test
    void recordsPipelineError() {
        recorder.recordPipelineError("classify", "TimeoutException");
        var counter = registry.find("ai.kafka.pipeline.error").tag("pipeline", "classify").tag("error.type", "TimeoutException").counter();
        assertThat(counter).isNotNull();
        assertThat(counter.count()).isEqualTo(1.0);
    }

    @Test
    void recordsDlqPublished() {
        recorder.recordDlqPublished("classify", "tickets.dlq");
        var counter = registry.find("ai.kafka.dlq.published").counter();
        assertThat(counter).isNotNull();
        assertThat(counter.count()).isEqualTo(1.0);
    }

    @Test
    void recordsIdempotencyCacheHit() {
        recorder.recordIdempotencyCacheHit("classify");
        var counter = registry.find("ai.kafka.idempotency.cache.hit").counter();
        assertThat(counter).isNotNull();
        assertThat(counter.count()).isEqualTo(1.0);
    }
}
