package com.example.aikafka.demo.model;

import java.time.Instant;

public record AutoResponse(String ticketId, String responseText, Instant sentAt) {}
