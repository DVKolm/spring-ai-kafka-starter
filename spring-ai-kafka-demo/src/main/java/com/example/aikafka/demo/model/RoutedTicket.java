package com.example.aikafka.demo.model;

public record RoutedTicket(String ticketId, ClassifiedTicket classified, Priority priority, String routingReason) {}
