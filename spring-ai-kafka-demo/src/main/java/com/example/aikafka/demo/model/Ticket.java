package com.example.aikafka.demo.model;

import java.time.Instant;

public record Ticket(String id, String customerEmail, String subject, String body, Instant createdAt) {}
