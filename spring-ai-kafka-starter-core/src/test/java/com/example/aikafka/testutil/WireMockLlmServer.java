package com.example.aikafka.testutil;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;

import static com.github.tomakehurst.wiremock.client.WireMock.*;

/**
 * Reusable WireMock wrapper that stubs the OpenAI /v1/chat/completions endpoint.
 */
public class WireMockLlmServer {

    private final WireMockServer server;

    public WireMockLlmServer() {
        this.server = new WireMockServer(WireMockConfiguration.options().dynamicPort());
    }

    public void start() {
        server.start();
    }

    public void stop() {
        server.stop();
    }

    public int port() {
        return server.port();
    }

    public void reset() {
        server.resetAll();
    }

    public void stubChatCompletion(String responseContent) {
        server.stubFor(post(urlEqualTo("/v1/chat/completions"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody(buildSuccessBody(responseContent))));
    }

    public void stubChatCompletionWithDelay(String content, int delayMs) {
        server.stubFor(post(urlEqualTo("/v1/chat/completions"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withFixedDelay(delayMs)
                        .withBody(buildSuccessBody(content))));
    }

    public void stubChatCompletionError(int httpStatus) {
        server.stubFor(post(urlEqualTo("/v1/chat/completions"))
                .willReturn(aResponse()
                        .withStatus(httpStatus)
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"error\":{\"message\":\"error\",\"type\":\"api_error\"}}")));
    }

    private String buildSuccessBody(String content) {
        String escaped = content.replace("\"", "\\\"");
        return """
                {
                  "id": "chatcmpl-test",
                  "object": "chat.completion",
                  "choices": [{
                    "index": 0,
                    "message": { "role": "assistant", "content": "%s" },
                    "finish_reason": "stop"
                  }],
                  "usage": { "prompt_tokens": 50, "completion_tokens": 20, "total_tokens": 70 }
                }
                """.formatted(escaped);
    }
}
