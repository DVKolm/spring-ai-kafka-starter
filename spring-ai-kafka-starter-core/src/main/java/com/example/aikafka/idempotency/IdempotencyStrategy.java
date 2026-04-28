package com.example.aikafka.idempotency;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Optional;

public interface IdempotencyStrategy {
    Optional<Object> get(String key);
    void put(String key, Object result);

    static String computeKey(String topic, int partition, long offset) {
        String raw = topic + ":" + partition + ":" + offset;
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(raw.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }
}
