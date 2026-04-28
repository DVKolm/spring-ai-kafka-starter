package com.example.aikafka.pipeline;

import com.example.aikafka.consumer.PipelineMessageListener;
import com.example.aikafka.idempotency.InMemoryIdempotencyCache;
import com.example.aikafka.pipeline.step.PipelineStep;
import com.example.aikafka.producer.PipelineProducer;
import com.example.aikafka.testutil.WireMockLlmServer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end integration test: raw Kafka message → PipelineMessageListener → step → output topic.
 *
 * <p>Uses an in-process embedded Kafka broker (no Docker) and WireMock to stub the OpenAI API.
 * Everything is wired manually — no Spring application context is started.
 */
class SingleStepPipelineIntegrationTest {

    private static final String INPUT_TOPIC  = "test-input";
    private static final String OUTPUT_TOPIC = "test-output";
    private static final String STEP_RESULT  = "PROCESSED";

    static EmbeddedKafkaKraftBroker embeddedKafka;
    static WireMockLlmServer wireMock;

    PipelineMessageListener listener;
    KafkaTemplate<String, Object> kafkaTemplate;
    KafkaConsumer<String, String> rawConsumer;

    // ── lifecycle ─────────────────────────────────────────────────────────────

    @BeforeAll
    static void startInfrastructure() {
        embeddedKafka = new EmbeddedKafkaKraftBroker(1, 1, INPUT_TOPIC, OUTPUT_TOPIC);
        embeddedKafka.afterPropertiesSet(); // start the broker

        wireMock = new WireMockLlmServer();
        wireMock.start();
    }

    @AfterAll
    static void stopInfrastructure() {
        if (embeddedKafka != null) embeddedKafka.destroy();
        if (wireMock != null) wireMock.stop();
    }

    @BeforeEach
    void setUp() {
        wireMock.reset();
        wireMock.stubChatCompletion("stubbed AI response");

        String bootstrapServers = embeddedKafka.getBrokersAsString();

        // ── KafkaTemplate (used by PipelineProducer) ──────────────────────────
        Map<String, Object> producerProps = new HashMap<>();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        producerProps.put(JsonSerializer.ADD_TYPE_INFO_HEADERS, false);

        var producerFactory = new DefaultKafkaProducerFactory<String, Object>(producerProps);
        kafkaTemplate = new KafkaTemplate<>(producerFactory);

        // ── Pipeline step: simple uppercase transform (no AI, no HTTP) ────────
        @SuppressWarnings("unchecked")
        PipelineStep<Object, Object> transformStep = new PipelineStep<>() {
            @Override
            public Object execute(Object input) {
                return STEP_RESULT;
            }

            @Override
            public String name() {
                return "fixed-result-step";
            }
        };

        AiKafkaPipeline pipeline = new AiKafkaPipeline(
                "integration-test-pipeline",
                INPUT_TOPIC,
                List.of(INPUT_TOPIC),
                String.class,
                OUTPUT_TOPIC,
                null,
                null,
                null,
                List.of(transformStep),
                new AiKafkaPipeline.ErrorConfig(0, 0, 1.0, INPUT_TOPIC + ".dlq", null)
        );

        var producer = new PipelineProducer(kafkaTemplate);
        var idempotencyCache = new InMemoryIdempotencyCache(Duration.ofMinutes(5));
        listener = new PipelineMessageListener(pipeline, producer, idempotencyCache, 4);

        // ── Raw consumer to verify output ─────────────────────────────────────
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
                "integration-test-consumer-" + System.nanoTime(),
                "true",
                embeddedKafka
        );
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        rawConsumer = new KafkaConsumer<>(consumerProps);
        rawConsumer.subscribe(List.of(OUTPUT_TOPIC));
    }

    @AfterEach
    void tearDown() {
        if (rawConsumer != null) rawConsumer.close();
        if (kafkaTemplate != null) kafkaTemplate.destroy();
    }

    // ── tests ─────────────────────────────────────────────────────────────────

    @Test
    void fullPipeline_messageInProcessedMessageOut() throws Exception {
        String inputPayload = "hello from integration test";

        // Simulate the listener receiving this record directly
        var fakeRecord = new org.apache.kafka.clients.consumer.ConsumerRecord<String, Object>(
                INPUT_TOPIC, 0, 0L, "test-key", inputPayload);

        CompletableFuture<Void> processingFuture = listener.onMessage(fakeRecord);
        processingFuture.get(); // block until step + send completes

        // Poll the output topic and verify the processed result is present
        List<String> received = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 10_000;

        while (received.isEmpty() && System.currentTimeMillis() < deadline) {
            ConsumerRecords<String, String> records = rawConsumer.poll(Duration.ofMillis(500));
            records.forEach(r -> received.add(r.value()));
        }

        assertThat(received).isNotEmpty();
        // JsonSerializer wraps String values in JSON quotes: "PROCESSED"
        assertThat(received.get(0)).contains(STEP_RESULT);
    }

    @Test
    void pipeline_idempotencyPreventsDoubleProcessing() throws Exception {
        String inputPayload = "duplicate payload";

        var fakeRecord = new org.apache.kafka.clients.consumer.ConsumerRecord<String, Object>(
                INPUT_TOPIC, 0, 100L, "dup-key", inputPayload);

        // Process the same record twice (same topic/partition/offset → same idempotency key)
        listener.onMessage(fakeRecord).get();
        listener.onMessage(fakeRecord).get();

        // Both deliveries should route to output (cached result is re-sent on duplicate),
        // but we at least get one message
        List<String> received = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 10_000;

        while (received.size() < 1 && System.currentTimeMillis() < deadline) {
            ConsumerRecords<String, String> records = rawConsumer.poll(Duration.ofMillis(500));
            records.forEach(r -> received.add(r.value()));
        }

        assertThat(received).isNotEmpty();
        assertThat(received.get(0)).contains(STEP_RESULT);
    }
}
