package com.example.aikafka.observability.health;

import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Status;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaHealthIndicatorTest {

    @Test
    void returnsDownWhenBrokerUnreachable() {
        var indicator = new KafkaHealthIndicator("localhost:19999", Duration.ofMillis(500));
        var health = indicator.health();
        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsKey("bootstrapServers");
    }
}
