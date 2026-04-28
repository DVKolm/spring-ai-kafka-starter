package com.example.aikafka.error;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class ErrorHeaderEnricherTest {

    @Test
    void allFiveHeadersArePresent() {
        var record = new ProducerRecord<>("dlq-topic", "key", (Object) "value");
        var exception = new RuntimeException("something went wrong");

        ErrorHeaderEnricher.enrich(record, "original-topic", exception, 2);

        assertHeader(record, "x-error-type");
        assertHeader(record, "x-error-message");
        assertHeader(record, "x-original-topic");
        assertHeader(record, "x-retry-count");
        assertHeader(record, "x-timestamp");
    }

    @Test
    void errorTypeContainsExceptionClassName() {
        var record = new ProducerRecord<>("dlq-topic", "key", (Object) "value");
        var exception = new IllegalArgumentException("bad input");

        ErrorHeaderEnricher.enrich(record, "source-topic", exception, 0);

        String errorType = headerValue(record, "x-error-type");
        assertThat(errorType).isEqualTo(IllegalArgumentException.class.getName());
    }

    @Test
    void nullExceptionMessageFallsBackToUnknown() {
        var record = new ProducerRecord<>("dlq-topic", "key", (Object) "value");
        var exception = new RuntimeException((String) null);

        ErrorHeaderEnricher.enrich(record, "source-topic", exception, 1);

        String errorMessage = headerValue(record, "x-error-message");
        assertThat(errorMessage).isEqualTo("unknown");
    }

    @Test
    void timestampIsValidIso8601() {
        var record = new ProducerRecord<>("dlq-topic", "key", (Object) "value");
        var exception = new RuntimeException("ts test");

        ErrorHeaderEnricher.enrich(record, "source-topic", exception, 0);

        String timestamp = headerValue(record, "x-timestamp");
        // Instant.parse throws DateTimeParseException if not valid ISO-8601
        assertThat(Instant.parse(timestamp)).isNotNull();
    }

    @Test
    void retryCountIsWrittenCorrectly() {
        var record = new ProducerRecord<>("dlq-topic", "key", (Object) "value");
        var exception = new RuntimeException("retry test");

        ErrorHeaderEnricher.enrich(record, "source-topic", exception, 5);

        String retryCount = headerValue(record, "x-retry-count");
        assertThat(retryCount).isEqualTo("5");
    }

    // ── helpers ───────────────────────────────────────────────────────────────

    private void assertHeader(ProducerRecord<?, ?> record, String headerName) {
        Header header = record.headers().lastHeader(headerName);
        assertThat(header)
                .as("Header '%s' should be present", headerName)
                .isNotNull();
    }

    private String headerValue(ProducerRecord<?, ?> record, String headerName) {
        Header header = record.headers().lastHeader(headerName);
        assertThat(header).as("Header '%s' should be present", headerName).isNotNull();
        return new String(header.value(), StandardCharsets.UTF_8);
    }
}
