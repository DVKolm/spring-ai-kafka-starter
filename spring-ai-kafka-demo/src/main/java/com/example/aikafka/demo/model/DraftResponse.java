package com.example.aikafka.demo.model;

public record DraftResponse(String ticketId, String responseText, String tone, double confidenceScore) {}
