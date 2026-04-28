package com.example.aikafka.demo.api;

import com.example.aikafka.demo.model.Ticket;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/tickets")
public class TicketController {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public TicketController(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public Ticket submitTicket(@RequestBody TicketRequest request) {
        var ticket = new Ticket(
                UUID.randomUUID().toString(),
                request.customerEmail(),
                request.subject(),
                request.body(),
                Instant.now()
        );
        kafkaTemplate.send("tickets.raw", ticket.id(), ticket);
        return ticket;
    }

    @GetMapping("/{id}")
    public Map<String, String> getTicket(@PathVariable String id) {
        return Map.of("ticketId", id, "status", "processing");
    }

    public record TicketRequest(String customerEmail, String subject, String body) {}
}
