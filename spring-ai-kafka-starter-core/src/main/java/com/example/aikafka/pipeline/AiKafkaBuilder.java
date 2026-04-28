package com.example.aikafka.pipeline;

import com.example.aikafka.autoconfigure.AiKafkaProperties;
import com.example.aikafka.pipeline.step.AiChatStep;
import com.example.aikafka.pipeline.step.FanOutStep;
import com.example.aikafka.pipeline.step.FilterStep;
import com.example.aikafka.pipeline.step.PipelineStep;
import com.example.aikafka.pipeline.step.RouteStep;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import java.util.function.Predicate;

public class AiKafkaBuilder {

    private final ChatClient chatClient;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final AiKafkaProperties properties;
    private final Function<String, String> promptResolver;

    private String name;
    private String inputTopic;
    private List<String> inputTopics;
    private Class<?> inputType;
    private String outputTopic;
    private RouteStep<?> dynamicRoute;
    private FanOutStep<?> fanOut;
    private FilterStep<?> filter;
    private final List<PipelineStep<Object, Object>> steps = new ArrayList<>();

    // error config state
    private int maxRetries = -1;       // -1 means "use default from properties"
    private long backoffInitialMs = -1;
    private double backoffMultiplier = -1;
    private String dlqTopic;
    private PipelineStep<Object, Object> fallbackStep;

    public AiKafkaBuilder(ChatClient chatClient,
                          KafkaTemplate<String, Object> kafkaTemplate,
                          AiKafkaProperties properties,
                          Function<String, String> promptResolver) {
        this.chatClient = chatClient;
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
        this.promptResolver = promptResolver;
    }

    // ── consume ──────────────────────────────────────────────────────────────

    public AiKafkaBuilder consume(String topic, Class<?> type) {
        this.inputTopic = topic;
        this.inputTopics = List.of(topic);
        this.inputType = type;
        return this;
    }

    public AiKafkaBuilder consumeMultiple(List<String> topics, Class<?> type) {
        this.inputTopics = List.copyOf(topics);
        this.inputTopic = topics.isEmpty() ? null : topics.get(0);
        this.inputType = type;
        return this;
    }

    // ── process ──────────────────────────────────────────────────────────────

    /**
     * Add an AI chat processing step.
     * Usage: {@code .process(ai -> ai.chat("my-prompt"))}
     * or    {@code .process(ai -> ai.chat("my-prompt", MyOutputType.class))}
     */
    @SuppressWarnings("unchecked")
    public AiKafkaBuilder process(Function<AiProcessSpec, Object> specFunction) {
        AiProcessSpec spec = new AiProcessSpec();
        specFunction.apply(spec);
        AiChatStep step = new AiChatStep(spec.promptName, spec.outputType, chatClient, promptResolver);
        steps.add((PipelineStep<Object, Object>) step);
        return this;
    }

    // ── filter ───────────────────────────────────────────────────────────────

    @SuppressWarnings("unchecked")
    public <T> AiKafkaBuilder filter(Predicate<T> predicate) {
        this.filter = new FilterStep<>(predicate);
        return this;
    }

    // ── routeTo ──────────────────────────────────────────────────────────────

    public AiKafkaBuilder routeTo(String topic) {
        this.outputTopic = topic;
        return this;
    }

    public <T> AiKafkaBuilder routeTo(Function<T, String> routingFunction) {
        this.dynamicRoute = new RouteStep<>(routingFunction);
        return this;
    }

    // ── fanOut ───────────────────────────────────────────────────────────────

    public <T> AiKafkaBuilder fanOut(Function<T, List<String>> topicsFunction) {
        this.fanOut = new FanOutStep<>(topicsFunction);
        return this;
    }

    // ── onError ──────────────────────────────────────────────────────────────

    public AiKafkaBuilder onError(ErrorSpec spec) {
        switch (spec.type()) {
            case RETRY -> {
                this.maxRetries = spec.retries();
                this.backoffInitialMs = spec.backoffMs();
                this.backoffMultiplier = 2.0;
            }
            case DLQ -> this.dlqTopic = spec.dlqTopic();
            case FALLBACK -> this.fallbackStep = spec.fallbackStep();
        }
        return this;
    }

    // ── static factory methods for error specs ───────────────────────────────

    public static ErrorSpec retry(int retries, Duration backoff) {
        return new ErrorSpec(ErrorSpec.Type.RETRY, retries, backoff.toMillis(), null, null);
    }

    public static ErrorSpec dlq(String topic) {
        return new ErrorSpec(ErrorSpec.Type.DLQ, 0, 0, topic, null);
    }

    @SuppressWarnings("unchecked")
    public static ErrorSpec fallback(Function<AiProcessSpec, Object> aiFunction) {
        AiProcessSpec spec = new AiProcessSpec();
        aiFunction.apply(spec);
        // Create a simple fallback step that just returns null — actual execution handled by pipeline engine
        PipelineStep<Object, Object> fallbackPipelineStep = new PipelineStep<>() {
            @Override
            public Object execute(Object input) { return null; }

            @Override
            public String name() { return "fallback"; }
        };
        return new ErrorSpec(ErrorSpec.Type.FALLBACK, 0, 0, null, fallbackPipelineStep);
    }

    // ── build ────────────────────────────────────────────────────────────────

    public AiKafkaPipeline build() {
        if (inputTopic == null) {
            throw new IllegalStateException("Pipeline must have a consume() input topic defined");
        }
        if (outputTopic == null && dynamicRoute == null) {
            throw new IllegalStateException("Pipeline must have an output: call routeTo(topic) or routeTo(function)");
        }

        // Resolve error config with defaults from properties
        int resolvedMaxRetries = maxRetries >= 0
                ? maxRetries
                : properties.getError().getMaxRetries();

        long resolvedBackoffMs = backoffInitialMs >= 0
                ? backoffInitialMs
                : properties.getError().getBackoffInitial().toMillis();

        double resolvedMultiplier = backoffMultiplier >= 0
                ? backoffMultiplier
                : properties.getError().getBackoffMultiplier();

        String resolvedDlq = dlqTopic != null
                ? dlqTopic
                : inputTopic + properties.getError().getDlqSuffix();

        var errorConfig = new AiKafkaPipeline.ErrorConfig(
                resolvedMaxRetries,
                resolvedBackoffMs,
                resolvedMultiplier,
                resolvedDlq,
                fallbackStep
        );

        String pipelineName = name != null ? name : inputTopic + "-pipeline";

        return new AiKafkaPipeline(
                pipelineName,
                inputTopic,
                inputTopics != null ? inputTopics : List.of(),
                inputType,
                outputTopic,
                dynamicRoute,
                fanOut,
                filter,
                List.copyOf(steps),
                errorConfig
        );
    }

    // ── name ─────────────────────────────────────────────────────────────────

    public AiKafkaBuilder name(String pipelineName) {
        this.name = pipelineName;
        return this;
    }

    // ── inner types ───────────────────────────────────────────────────────────

    /**
     * Captures prompt configuration from the lambda passed to {@code process()}.
     */
    public static class AiProcessSpec {
        String promptName;
        Class<?> outputType;

        public String chat(String promptName) {
            this.promptName = promptName;
            return "";
        }

        public <T> T chat(String promptName, Class<T> outputType) {
            this.promptName = promptName;
            this.outputType = outputType;
            return null;
        }
    }

    /**
     * Describes a single error-handling directive (retry, DLQ, or fallback).
     */
    public record ErrorSpec(
            Type type,
            int retries,
            long backoffMs,
            String dlqTopic,
            PipelineStep<Object, Object> fallbackStep
    ) {
        public enum Type { RETRY, DLQ, FALLBACK }
    }
}
