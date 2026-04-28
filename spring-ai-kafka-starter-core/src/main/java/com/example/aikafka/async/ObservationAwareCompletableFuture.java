package com.example.aikafka.async;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;

import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/**
 * Utility to propagate Micrometer observation (trace) context into async threads.
 * Without this, the observation scope is lost when execution moves to a virtual thread.
 */
public final class ObservationAwareCompletableFuture {

    private ObservationAwareCompletableFuture() {}

    /**
     * Runs {@code supplier} inside an active observation scope on an async (virtual) thread,
     * ensuring trace context is propagated correctly.
     *
     * @param supplier  the work to execute
     * @param observation the current observation (may be null — safe, behaves as no-op)
     * @param registry  the ObservationRegistry for scoping
     * @param <T>       result type
     * @return a CompletableFuture that completes with the supplier result
     */
    public static <T> CompletableFuture<T> supplyAsync(
            Supplier<T> supplier,
            Observation observation,
            ObservationRegistry registry) {

        return CompletableFuture.supplyAsync(() -> {
            if (observation == null || registry.isNoop()) {
                return supplier.get();
            }
            try (Observation.Scope scope = observation.openScope()) {
                return supplier.get();
            }
        });
    }
}
