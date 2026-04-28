package com.example.aikafka.observability.health;

import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

public class AiProviderHealthIndicator implements HealthIndicator {

    private final String baseUrl;
    private final Duration timeout;
    private final HttpClient httpClient;

    public AiProviderHealthIndicator(String baseUrl, Duration timeout) {
        this.baseUrl = baseUrl;
        this.timeout = timeout;
        this.httpClient = HttpClient.newBuilder().connectTimeout(timeout).build();
    }

    @Override
    public Health health() {
        try {
            var request = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl + "/v1/models"))
                    .timeout(timeout)
                    .GET()
                    .build();
            var response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

            if (response.statusCode() >= 200 && response.statusCode() < 300) {
                return Health.up()
                        .withDetail("provider", baseUrl)
                        .withDetail("status", response.statusCode())
                        .build();
            } else if (response.statusCode() == 401) {
                // Auth required means provider is reachable
                return Health.up()
                        .withDetail("provider", baseUrl)
                        .withDetail("status", "reachable (auth required)")
                        .build();
            } else {
                return Health.down()
                        .withDetail("provider", baseUrl)
                        .withDetail("status", response.statusCode())
                        .build();
            }
        } catch (Exception e) {
            return Health.down()
                    .withDetail("provider", baseUrl)
                    .withException(e)
                    .build();
        }
    }
}
