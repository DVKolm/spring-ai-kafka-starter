package com.example.aikafka.error;

import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

/**
 * Static utility that enriches a {@link ProducerRecord} with standardized error headers
 * for DLQ (Dead Letter Queue) routing and observability.
 *
 * <p>Headers added:
 * <ul>
 *   <li>{@code x-error-type} — fully-qualified exception class name</li>
 *   <li>{@code x-error-message} — exception message, or {@code "unknown"} if null</li>
 *   <li>{@code x-original-topic} — the source topic from which the record originated</li>
 *   <li>{@code x-retry-count} — number of processing retries attempted</li>
 *   <li>{@code x-timestamp} — ISO-8601 UTC timestamp of the failure</li>
 * </ul>
 */
public final class ErrorHeaderEnricher {

    private ErrorHeaderEnricher() {
        // utility class
    }

    /**
     * Enriches the given producer record with error diagnostic headers.
     *
     * @param record        the record to enrich (mutated in place)
     * @param originalTopic the Kafka topic from which the original message was consumed
     * @param exception     the exception that caused the failure
     * @param retryCount    the number of retries already attempted
     */
    public static void enrich(ProducerRecord<?, ?> record,
                               String originalTopic,
                               Exception exception,
                               int retryCount) {
        var headers = record.headers();

        headers.add("x-error-type", toBytes(exception.getClass().getName()));
        headers.add("x-error-message", toBytes(exception.getMessage() != null ? exception.getMessage() : "unknown"));
        headers.add("x-original-topic", toBytes(originalTopic));
        headers.add("x-retry-count", toBytes(String.valueOf(retryCount)));
        headers.add("x-timestamp", toBytes(Instant.now().toString()));
    }

    private static byte[] toBytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
