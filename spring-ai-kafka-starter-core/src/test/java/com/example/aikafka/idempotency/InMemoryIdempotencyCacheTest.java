package com.example.aikafka.idempotency;

import org.junit.jupiter.api.Test;
import java.time.Duration;
import static org.assertj.core.api.Assertions.assertThat;

class InMemoryIdempotencyCacheTest {

    @Test
    void returnsEmptyForUnseenKey() {
        var cache = new InMemoryIdempotencyCache(Duration.ofHours(1));
        assertThat(cache.get("unknown")).isEmpty();
    }

    @Test
    void storesAndRetrievesResult() {
        var cache = new InMemoryIdempotencyCache(Duration.ofHours(1));
        cache.put("key1", "result1");
        assertThat(cache.get("key1")).contains("result1");
    }

    @Test
    void computesKeyFromTopicPartitionOffset() {
        var key = IdempotencyStrategy.computeKey("my-topic", 2, 42L);
        assertThat(key).isNotEmpty();
        var sameKey = IdempotencyStrategy.computeKey("my-topic", 2, 42L);
        assertThat(key).isEqualTo(sameKey);
        var differentKey = IdempotencyStrategy.computeKey("my-topic", 2, 43L);
        assertThat(key).isNotEqualTo(differentKey);
    }

    @Test
    void evictsExpiredEntries() throws InterruptedException {
        var cache = new InMemoryIdempotencyCache(Duration.ofMillis(50));
        cache.put("key1", "result1");
        assertThat(cache.get("key1")).contains("result1");
        Thread.sleep(100);
        assertThat(cache.get("key1")).isEmpty();
    }
}
