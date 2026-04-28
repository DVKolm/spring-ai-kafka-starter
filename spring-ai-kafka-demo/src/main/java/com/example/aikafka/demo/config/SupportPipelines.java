package com.example.aikafka.demo.config;

import com.example.aikafka.demo.model.AutoResponse;
import com.example.aikafka.demo.model.ClassifiedTicket;
import com.example.aikafka.demo.model.DraftResponse;
import com.example.aikafka.demo.model.QualityCheckedResponse;
import com.example.aikafka.demo.model.RoutedTicket;
import com.example.aikafka.demo.model.Ticket;
import com.example.aikafka.pipeline.AiKafkaBuilder;
import com.example.aikafka.pipeline.AiKafkaPipeline;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.List;

import static com.example.aikafka.pipeline.AiKafkaBuilder.dlq;
import static com.example.aikafka.pipeline.AiKafkaBuilder.fallback;
import static com.example.aikafka.pipeline.AiKafkaBuilder.retry;

@Configuration
public class SupportPipelines {

    @Bean
    public AiKafkaPipeline classifyPipeline(AiKafkaBuilder builder) {
        return builder
                .consume("tickets.raw", Ticket.class)
                .process(ai -> ai.chat("classify-ticket", ClassifiedTicket.class))
                .routeTo("tickets.classified")
                .fanOut(ticket -> List.of("audit.events"))
                .onError(retry(3, Duration.ofSeconds(1)))
                .onError(dlq("tickets.raw.dlq"))
                .build();
    }

    @Bean
    public AiKafkaPipeline routePipeline(AiKafkaBuilder builder) {
        return builder
                .consume("tickets.classified", ClassifiedTicket.class)
                .process(ai -> ai.chat("route-ticket", RoutedTicket.class))
                .<RoutedTicket>routeTo(ticket -> switch (ticket.priority()) {
                    case URGENT -> "tickets.urgent";
                    case NORMAL -> "tickets.normal";
                    case AUTO_RESOLVE -> "tickets.auto";
                })
                .onError(retry(3, Duration.ofSeconds(2)))
                .onError(dlq("tickets.classified.dlq"))
                .build();
    }

    @Bean
    public AiKafkaPipeline draftResponsePipeline(AiKafkaBuilder builder) {
        return builder
                .consumeMultiple(List.of("tickets.urgent", "tickets.normal"), RoutedTicket.class)
                .process(ai -> ai.chat("draft-response", DraftResponse.class))
                .process(ai -> ai.chat("quality-check", QualityCheckedResponse.class))
                .routeTo("responses.draft")
                .onError(fallback(ai -> ai.chat("simple-draft-response", DraftResponse.class)))
                .onError(dlq("responses.dlq"))
                .build();
    }

    @Bean
    public AiKafkaPipeline autoRespondPipeline(AiKafkaBuilder builder) {
        return builder
                .consume("tickets.auto", RoutedTicket.class)
                .process(ai -> ai.chat("auto-respond", AutoResponse.class))
                .routeTo("responses.sent")
                .onError(retry(2, Duration.ofSeconds(1)))
                .onError(dlq("tickets.auto.dlq"))
                .build();
    }
}
