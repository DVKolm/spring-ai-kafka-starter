package com.example.aikafka.pipeline;

import com.example.aikafka.autoconfigure.AiKafkaProperties;
import com.example.aikafka.consumer.PipelineMessageListener;
import com.example.aikafka.idempotency.IdempotencyStrategy;
import com.example.aikafka.producer.PipelineProducer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Registry that creates and manages a {@link ConcurrentMessageListenerContainer} for
 * each registered {@link AiKafkaPipeline}.
 *
 * <p>Call {@link #register(AiKafkaPipeline)} for every pipeline at application startup,
 * then {@link #stopAll()} during shutdown (Spring's {@code @PreDestroy} or a
 * {@code DisposableBean} implementation in the owning configuration class).
 */
public class AiKafkaPipelineRegistry {

    private static final Logger log = LoggerFactory.getLogger(AiKafkaPipelineRegistry.class);

    private final AiKafkaProperties properties;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final IdempotencyStrategy idempotencyStrategy;
    private final String bootstrapServers;

    private final List<ConcurrentMessageListenerContainer<String, Object>> containers = new ArrayList<>();

    public AiKafkaPipelineRegistry(AiKafkaProperties properties,
                                   KafkaTemplate<String, Object> kafkaTemplate,
                                   IdempotencyStrategy idempotencyStrategy,
                                   String bootstrapServers) {
        this.properties = properties;
        this.kafkaTemplate = kafkaTemplate;
        this.idempotencyStrategy = idempotencyStrategy;
        this.bootstrapServers = bootstrapServers;
    }

    /**
     * Creates and starts a Kafka listener container for the given pipeline.
     *
     * @param pipeline the pipeline to register
     */
    public void register(AiKafkaPipeline pipeline) {
        log.info("Registering pipeline '{}'", pipeline.name());

        var producer = new PipelineProducer(kafkaTemplate);
        var listener = new PipelineMessageListener(
                pipeline,
                producer,
                idempotencyStrategy,
                properties.getProcessing().getMaxConcurrentAiCalls()
        );

        var consumerFactory = buildConsumerFactory(pipeline);

        String[] topics = resolveTopics(pipeline);
        var containerProps = new ContainerProperties(topics);
        containerProps.setAckMode(AckMode.MANUAL);
        containerProps.setAsyncAcks(true);
        containerProps.setObservationEnabled(true);

        containerProps.setMessageListener(
                (AcknowledgingMessageListener<String, Object>) (record, acknowledgment) ->
                        listener.onMessage(record)
                                .whenComplete((result, ex) -> {
                                    if (ex != null) {
                                        log.error("Pipeline '{}' failed processing record at offset {}: {}",
                                                pipeline.name(), record.offset(), ex.getMessage(), ex);
                                    }
                                    if (acknowledgment != null) {
                                        acknowledgment.acknowledge();
                                    }
                                })
        );

        var container = new ConcurrentMessageListenerContainer<>(consumerFactory, containerProps);
        container.setConcurrency(properties.getConsumer().getConcurrency());
        container.setBeanName("ai-kafka-container-" + pipeline.name());

        container.start();
        containers.add(container);

        log.info("Started listener container for pipeline '{}' on topics {}", pipeline.name(), List.of(topics));
    }

    /**
     * Stops all managed listener containers.
     */
    public void stopAll() {
        containers.forEach(container -> {
            try {
                container.stop();
            } catch (Exception e) {
                log.warn("Error stopping container {}: {}", container.getBeanName(), e.getMessage());
            }
        });
        containers.clear();
    }

    // ── private helpers ───────────────────────────────────────────────────────

    private DefaultKafkaConsumerFactory<String, Object> buildConsumerFactory(AiKafkaPipeline pipeline) {
        AiKafkaProperties.Consumer consumerProps = properties.getConsumer();
        AiKafkaProperties.Json jsonProps = properties.getJson();

        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.GROUP_ID_CONFIG,
                consumerProps.getGroupIdPrefix() + "-" + pipeline.name());
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, consumerProps.getAutoOffsetReset());
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, consumerProps.getMaxPollRecords());
        config.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, consumerProps.getMaxPollIntervalMs());
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        config.put(JsonDeserializer.TRUSTED_PACKAGES, jsonProps.getTrustedPackages());
        config.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, jsonProps.isIncludeTypeHeaders());

        if (pipeline.inputType() != null) {
            config.put(JsonDeserializer.VALUE_DEFAULT_TYPE, pipeline.inputType().getName());
        }

        return new DefaultKafkaConsumerFactory<>(config);
    }

    private String[] resolveTopics(AiKafkaPipeline pipeline) {
        List<String> topics = pipeline.inputTopics();
        if (topics != null && !topics.isEmpty()) {
            return topics.toArray(String[]::new);
        }
        if (pipeline.inputTopic() != null) {
            return new String[]{pipeline.inputTopic()};
        }
        throw new IllegalArgumentException(
                "Pipeline '" + pipeline.name() + "' has no input topics defined");
    }
}
