package com.example.aikafka.error;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * Publishes failed records to a Dead Letter Queue (DLQ) topic with enriched error headers.
 *
 * <p>The original record's key and value are preserved. Error context is attached as
 * Kafka headers via {@link ErrorHeaderEnricher}.
 */
public class DlqPublisher {

    private static final Logger log = LoggerFactory.getLogger(DlqPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public DlqPublisher(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Publishes the original consumer record to the specified DLQ topic, adding error headers.
     *
     * @param original   the consumer record that failed processing
     * @param dlqTopic   the DLQ topic to publish to
     * @param exception  the exception that caused the failure
     * @param retryCount the number of retries already attempted
     */
    public void publish(ConsumerRecord<String, Object> original,
                        String dlqTopic,
                        Exception exception,
                        int retryCount) {
        var dlqRecord = new ProducerRecord<String, Object>(dlqTopic, original.key(), original.value());

        ErrorHeaderEnricher.enrich(dlqRecord, original.topic(), exception, retryCount);

        kafkaTemplate.send(dlqRecord)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish record (topic={}, partition={}, offset={}) to DLQ '{}': {}",
                                original.topic(), original.partition(), original.offset(), dlqTopic, ex.getMessage(), ex);
                    } else {
                        log.info("Published record (topic={}, partition={}, offset={}) to DLQ '{}' at offset {}",
                                original.topic(), original.partition(), original.offset(),
                                dlqTopic, result.getRecordMetadata().offset());
                    }
                });
    }
}
