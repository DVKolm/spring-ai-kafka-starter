package com.example.aikafka.demo.model;

import java.time.Duration;
import java.time.Instant;

public record AuditEvent(String ticketId, String pipelineStep, String model, int inputTokens, int outputTokens, Duration latency, Instant timestamp) {}
