package com.example.aikafka.demo.model;

public record ClassifiedTicket(String ticketId, Ticket original, Category category, Sentiment sentiment, String summary) {}
