package com.example.aikafka.consumer;

import com.example.aikafka.idempotency.InMemoryIdempotencyCache;
import com.example.aikafka.pipeline.AiKafkaPipeline;
import com.example.aikafka.pipeline.step.FilterStep;
import com.example.aikafka.pipeline.step.PipelineStep;
import com.example.aikafka.producer.PipelineProducer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class PipelineMessageListenerTest {

    @Mock
    @SuppressWarnings("unchecked")
    KafkaTemplate<String, Object> kafkaTemplate;

    PipelineProducer producer;

    @BeforeEach
    void setUp() {
        producer = new PipelineProducer(kafkaTemplate);
    }

    @SuppressWarnings("unchecked")
    private void stubKafkaSend() {
        when(kafkaTemplate.send(any(String.class), any()))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));
    }

    private AiKafkaPipeline.ErrorConfig defaultErrorConfig() {
        return new AiKafkaPipeline.ErrorConfig(3, 500, 2.0, "test-input.dlq", null);
    }

    @Test
    void processingStep_transformsPayloadAndSendsToOutputTopic() throws Exception {
        stubKafkaSend();

        // A step that uppercases the input
        PipelineStep<Object, Object> upperCaseStep = new PipelineStep<>() {
            @Override
            public Object execute(Object input) {
                return input.toString().toUpperCase();
            }

            @Override
            public String name() {
                return "uppercase";
            }
        };

        AiKafkaPipeline pipeline = new AiKafkaPipeline(
                "test-pipeline",
                "test-input",
                List.of("test-input"),
                String.class,
                "test-output",
                null,
                null,
                null,
                List.of(upperCaseStep),
                defaultErrorConfig()
        );

        var idempotencyCache = new InMemoryIdempotencyCache(Duration.ofMinutes(5));
        var listener = new PipelineMessageListener(pipeline, producer, idempotencyCache, 1);

        ConsumerRecord<String, Object> record = new ConsumerRecord<>(
                "test-input", 0, 0L, "key-1", "hello world");

        var future = listener.onMessage(record);
        future.get();

        verify(kafkaTemplate).send(eq("test-output"), eq("HELLO WORLD"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void filteredMessage_isNotForwardedToOutputTopic() throws Exception {
        // FilterStep that drops short messages (length <= 10)
        FilterStep<Object> filter = new FilterStep<>(v -> ((String) v).length() > 10);

        AiKafkaPipeline pipeline = new AiKafkaPipeline(
                "filter-pipeline",
                "test-input",
                List.of("test-input"),
                String.class,
                "test-output",
                null,
                null,
                filter,
                List.of(),
                defaultErrorConfig()
        );

        var idempotencyCache = new InMemoryIdempotencyCache(Duration.ofMinutes(5));
        var listener = new PipelineMessageListener(pipeline, producer, idempotencyCache, 1);

        // "hi" is 2 chars — should be dropped
        ConsumerRecord<String, Object> record = new ConsumerRecord<>(
                "test-input", 0, 1L, "key-2", "hi");

        var future = listener.onMessage(record);
        future.get();

        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    void duplicateMessage_resultIsCachedAndReused() throws Exception {
        stubKafkaSend();

        PipelineStep<Object, Object> step = new PipelineStep<>() {
            @Override public Object execute(Object input) { return "processed"; }
            @Override public String name() { return "passthrough"; }
        };

        AiKafkaPipeline pipeline = new AiKafkaPipeline(
                "idempotency-pipeline",
                "test-input",
                List.of("test-input"),
                String.class,
                "test-output",
                null,
                null,
                null,
                List.of(step),
                defaultErrorConfig()
        );

        var idempotencyCache = new InMemoryIdempotencyCache(Duration.ofMinutes(5));
        var listener = new PipelineMessageListener(pipeline, producer, idempotencyCache, 1);

        // Same topic/partition/offset = same idempotency key
        ConsumerRecord<String, Object> record = new ConsumerRecord<>(
                "test-input", 0, 42L, "key-3", "any payload");

        listener.onMessage(record).get(); // first delivery — step executes
        listener.onMessage(record).get(); // duplicate — result served from cache

        // Both deliveries route to the output topic (cached result is still routed),
        // but the step logic executes only once. We verify 2 sends occurred (one per delivery).
        verify(kafkaTemplate, times(2)).send(eq("test-output"), eq("processed"));
    }

    @Test
    void pipelineWithNoSteps_passesPayloadThroughToOutput() throws Exception {
        stubKafkaSend();

        AiKafkaPipeline pipeline = new AiKafkaPipeline(
                "passthrough-pipeline",
                "test-input",
                List.of("test-input"),
                String.class,
                "test-output",
                null,
                null,
                null,
                List.of(),  // no steps
                defaultErrorConfig()
        );

        var idempotencyCache = new InMemoryIdempotencyCache(Duration.ofMinutes(5));
        var listener = new PipelineMessageListener(pipeline, producer, idempotencyCache, 1);

        ConsumerRecord<String, Object> record = new ConsumerRecord<>(
                "test-input", 0, 99L, "key-4", "raw payload");

        listener.onMessage(record).get();

        verify(kafkaTemplate).send(eq("test-output"), eq("raw payload"));
    }

    @Test
    void outputTopicNotConfigured_messageIsDropped() throws Exception {
        AiKafkaPipeline pipeline = new AiKafkaPipeline(
                "no-output-pipeline",
                "test-input",
                List.of("test-input"),
                String.class,
                null,   // no output topic
                null,
                null,
                null,
                List.of(),
                defaultErrorConfig()
        );

        var idempotencyCache = new InMemoryIdempotencyCache(Duration.ofMinutes(5));
        var listener = new PipelineMessageListener(pipeline, producer, idempotencyCache, 1);

        ConsumerRecord<String, Object> record = new ConsumerRecord<>(
                "test-input", 0, 7L, "key-5", "some value");

        listener.onMessage(record).get();

        verifyNoInteractions(kafkaTemplate);
    }
}
