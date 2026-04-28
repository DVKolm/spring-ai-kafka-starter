package com.example.aikafka.demo.model;

public record QualityCheckedResponse(String ticketId, String responseText, boolean approved, String feedback) {}
