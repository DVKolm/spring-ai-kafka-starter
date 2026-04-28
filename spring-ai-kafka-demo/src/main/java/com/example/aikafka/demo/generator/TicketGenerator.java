package com.example.aikafka.demo.generator;

import com.example.aikafka.demo.model.Ticket;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Component
@ConditionalOnProperty(name = "spring.ai-kafka.demo.generate-tickets", havingValue = "true")
public class TicketGenerator implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(TicketGenerator.class);
    private final KafkaTemplate<String, Object> kafkaTemplate;

    private static final List<SampleTicket> SAMPLES = List.of(
        new SampleTicket("billing@test.com", "Double charge on my account", "I was charged twice for my subscription this month. Order #12345. Please refund the duplicate charge immediately."),
        new SampleTicket("tech@test.com", "App crashes on login", "Every time I try to log in on Android, the app crashes. I've tried reinstalling but the issue persists. Version 3.2.1."),
        new SampleTicket("account@test.com", "Reset my password", "I forgot my password and the reset email isn't arriving. My email is user@example.com."),
        new SampleTicket("angry@test.com", "THIS IS UNACCEPTABLE", "I've been waiting 3 weeks for my refund! Every time I call I get transferred. Fix this NOW or I'm going to my bank."),
        new SampleTicket("happy@test.com", "Great service, quick question", "Love your product! Quick question - can I upgrade my plan mid-cycle?"),
        new SampleTicket("billing2@test.com", "Cancel subscription", "I'd like to cancel my premium subscription. Please confirm when it will end and if I'll get a prorated refund."),
        new SampleTicket("tech2@test.com", "API rate limiting issue", "We're hitting rate limits on your API even though our dashboard shows we're under our quota. Can you check?"),
        new SampleTicket("general@test.com", "Feature request: dark mode", "Would love to see dark mode added. Any plans for this?"),
        new SampleTicket("urgent@test.com", "Security concern", "I received a suspicious email that looks like it came from your company. It asked for my credit card info. Is this legitimate?"),
        new SampleTicket("account2@test.com", "Update billing address", "I recently moved. How do I update my billing address? I can't find the option in settings.")
    );

    public TicketGenerator(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @Override
    public void run(String... args) throws Exception {
        log.info("Generating {} sample tickets...", SAMPLES.size());
        for (var sample : SAMPLES) {
            var ticket = new Ticket(
                    UUID.randomUUID().toString(),
                    sample.email(),
                    sample.subject(),
                    sample.body(),
                    Instant.now()
            );
            kafkaTemplate.send("tickets.raw", ticket.id(), ticket);
            log.info("Generated ticket: {} - {}", ticket.id(), ticket.subject());
            TimeUnit.SECONDS.sleep(2);
        }
        log.info("Ticket generation complete.");
    }

    private record SampleTicket(String email, String subject, String body) {}
}
