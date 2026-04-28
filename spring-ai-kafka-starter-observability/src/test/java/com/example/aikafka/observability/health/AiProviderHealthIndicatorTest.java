package com.example.aikafka.observability.health;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Status;

import java.time.Duration;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static org.assertj.core.api.Assertions.assertThat;

class AiProviderHealthIndicatorTest {

    private WireMockServer wireMock;
    private AiProviderHealthIndicator indicator;

    @BeforeEach
    void setUp() {
        wireMock = new WireMockServer(WireMockConfiguration.options().dynamicPort());
        wireMock.start();
        indicator = new AiProviderHealthIndicator("http://localhost:" + wireMock.port(), Duration.ofSeconds(5));
    }

    @AfterEach
    void tearDown() {
        wireMock.stop();
    }

    @Test
    void returnsUpWhen200() {
        wireMock.stubFor(get(urlEqualTo("/v1/models"))
                .willReturn(aResponse().withStatus(200).withBody("{\"data\":[]}")));

        var health = indicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.UP);
        assertThat(health.getDetails()).containsKey("provider");
        assertThat(health.getDetails().get("status")).isEqualTo(200);
    }

    @Test
    void returnsUpWhen401_ProviderReachable() {
        wireMock.stubFor(get(urlEqualTo("/v1/models"))
                .willReturn(aResponse().withStatus(401)));

        var health = indicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.UP);
        assertThat(health.getDetails().get("status")).isEqualTo("reachable (auth required)");
    }

    @Test
    void returnsDownWhen500() {
        wireMock.stubFor(get(urlEqualTo("/v1/models"))
                .willReturn(aResponse().withStatus(500)));

        var health = indicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails().get("status")).isEqualTo(500);
    }

    @Test
    void returnsDownWhenUnreachable() {
        wireMock.stop();

        var health = indicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsKey("provider");
    }
}
