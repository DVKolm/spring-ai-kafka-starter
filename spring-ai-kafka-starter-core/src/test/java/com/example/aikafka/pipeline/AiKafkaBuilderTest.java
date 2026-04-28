package com.example.aikafka.pipeline;

import com.example.aikafka.autoconfigure.AiKafkaProperties;
import org.junit.jupiter.api.Test;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.kafka.core.KafkaTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

class AiKafkaBuilderTest {

    private final ChatClient chatClient = mock(ChatClient.class);
    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
    private final AiKafkaProperties properties = new AiKafkaProperties();

    private AiKafkaBuilder builder() {
        return new AiKafkaBuilder(chatClient, kafkaTemplate, properties, name -> "prompt: {input}");
    }

    @Test
    void buildsSimplePipeline() {
        var pipeline = builder()
                .consume("input-topic", String.class)
                .process(ai -> ai.chat("my-prompt"))
                .routeTo("output-topic")
                .build();

        assertThat(pipeline.inputTopic()).isEqualTo("input-topic");
        assertThat(pipeline.outputTopic()).isEqualTo("output-topic");
        assertThat(pipeline.steps()).hasSize(1);
    }

    @Test
    void buildsMultiStepPipeline() {
        var pipeline = builder()
                .consume("input", String.class)
                .process(ai -> ai.chat("step1"))
                .process(ai -> ai.chat("step2"))
                .routeTo("output")
                .build();

        assertThat(pipeline.steps()).hasSize(2);
    }

    @Test
    void buildsPipelineWithDynamicRouting() {
        var pipeline = builder()
                .consume("input", String.class)
                .process(ai -> ai.chat("classify"))
                .routeTo((String result) -> result.contains("urgent") ? "urgent" : "normal")
                .build();

        assertThat(pipeline.dynamicRoute()).isNotNull();
    }

    @Test
    void buildsPipelineWithFanOut() {
        var pipeline = builder()
                .consume("input", String.class)
                .process(ai -> ai.chat("process"))
                .routeTo("output")
                .fanOut(result -> java.util.List.of("audit.events"))
                .build();

        assertThat(pipeline.fanOut()).isNotNull();
    }

    @Test
    void buildsPipelineWithErrorConfig() {
        var pipeline = builder()
                .consume("input", String.class)
                .process(ai -> ai.chat("process"))
                .routeTo("output")
                .onError(AiKafkaBuilder.retry(3, java.time.Duration.ofSeconds(1)))
                .onError(AiKafkaBuilder.dlq("input.dlq"))
                .build();

        assertThat(pipeline.errorConfig().maxRetries()).isEqualTo(3);
        assertThat(pipeline.errorConfig().dlqTopic()).isEqualTo("input.dlq");
    }

    @Test
    void failsWithoutConsume() {
        assertThatThrownBy(() -> builder().routeTo("output").build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("consume");
    }

    @Test
    void failsWithoutOutput() {
        assertThatThrownBy(() -> builder().consume("input", String.class).build())
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void defaultDlqTopicFromInputTopic() {
        var pipeline = builder()
                .consume("my-events", String.class)
                .process(ai -> ai.chat("process"))
                .routeTo("output")
                .build();

        assertThat(pipeline.errorConfig().dlqTopic()).isEqualTo("my-events.dlq");
    }
}
