package com.example.aikafka.idempotency;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

public class InMemoryIdempotencyCache implements IdempotencyStrategy {
    private final ConcurrentHashMap<String, CacheEntry> cache = new ConcurrentHashMap<>();
    private final Duration ttl;

    public InMemoryIdempotencyCache(Duration ttl) {
        this.ttl = ttl;
    }

    @Override
    public Optional<Object> get(String key) {
        var entry = cache.get(key);
        if (entry == null) return Optional.empty();
        if (entry.isExpired()) {
            cache.remove(key);
            return Optional.empty();
        }
        return Optional.of(entry.result());
    }

    @Override
    public void put(String key, Object result) {
        cache.put(key, new CacheEntry(result, Instant.now().plus(ttl)));
    }

    private record CacheEntry(Object result, Instant expiresAt) {
        boolean isExpired() { return Instant.now().isAfter(expiresAt); }
    }
}
