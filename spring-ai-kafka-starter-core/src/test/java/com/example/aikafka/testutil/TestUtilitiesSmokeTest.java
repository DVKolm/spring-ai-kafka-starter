package com.example.aikafka.testutil;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Smoke test for WireMockLlmServer (no Docker required).
 * Kafka container smoke test lives in KafkaTestSupportSmokeTest.
 */
class TestUtilitiesSmokeTest {

    private WireMockLlmServer llmServer;

    @BeforeEach
    void setUp() {
        llmServer = new WireMockLlmServer();
        llmServer.start();
    }

    @AfterEach
    void tearDown() {
        llmServer.stop();
    }

    @Test
    void stubsChatCompletion() throws Exception {
        llmServer.stubChatCompletion("Hello, world!");

        HttpResponse<String> response = post("/v1/chat/completions", "{\"model\":\"gpt-4\",\"messages\":[]}");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("Hello, world!");
        assertThat(response.body()).contains("chatcmpl-test");
    }

    @Test
    void stubsErrorResponse() throws Exception {
        llmServer.stubChatCompletionError(429);

        HttpResponse<String> response = post("/v1/chat/completions", "{\"model\":\"gpt-4\",\"messages\":[]}");

        assertThat(response.statusCode()).isEqualTo(429);
    }

    @Test
    void resetClearsStubs() throws Exception {
        llmServer.stubChatCompletion("initial");
        llmServer.reset();
        llmServer.stubChatCompletion("after reset");

        HttpResponse<String> response = post("/v1/chat/completions", "{\"model\":\"gpt-4\",\"messages\":[]}");

        assertThat(response.body()).contains("after reset");
        assertThat(response.body()).doesNotContain("initial");
    }

    @Test
    void stubsDelayedResponse() throws Exception {
        llmServer.stubChatCompletionWithDelay("slow response", 100);

        long start = System.currentTimeMillis();
        HttpResponse<String> response = post("/v1/chat/completions", "{\"model\":\"gpt-4\",\"messages\":[]}");
        long elapsed = System.currentTimeMillis() - start;

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("slow response");
        assertThat(elapsed).isGreaterThanOrEqualTo(100);
    }

    private HttpResponse<String> post(String path, String body) throws Exception {
        HttpClient client = HttpClient.newHttpClient();
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + llmServer.port() + path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
