package com.example.aikafka.pipeline.step;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PipelineStepTest {

    @Test
    void filterStep_passes_when_predicate_is_true() {
        FilterStep<String> step = new FilterStep<>(s -> s.startsWith("hello"));
        assertThat(step.execute("hello world")).isEqualTo("hello world");
    }

    @Test
    void filterStep_returns_null_when_predicate_is_false() {
        FilterStep<String> step = new FilterStep<>(s -> s.startsWith("hello"));
        assertThat(step.execute("goodbye world")).isNull();
    }

    @Test
    void filterStep_name_is_filter() {
        FilterStep<String> step = new FilterStep<>(s -> true);
        assertThat(step.name()).isEqualTo("filter");
    }

    @Test
    void routeStep_resolves_correct_topic() {
        RouteStep<String> step = new RouteStep<>(s -> s.contains("error") ? "errors-topic" : "default-topic");
        assertThat(step.resolve("error occurred")).isEqualTo("errors-topic");
        assertThat(step.resolve("normal message")).isEqualTo("default-topic");
    }

    @Test
    void fanOutStep_resolves_multiple_topics() {
        FanOutStep<String> step = new FanOutStep<>(s -> List.of("topic-a", "topic-b", "topic-c"));
        List<String> topics = step.resolveTopics("any input");
        assertThat(topics).containsExactly("topic-a", "topic-b", "topic-c");
    }

    @Test
    void fanOutStep_resolves_topics_based_on_input() {
        FanOutStep<String> step = new FanOutStep<>(s ->
                s.equals("broadcast") ? List.of("t1", "t2", "t3") : List.of("t1")
        );
        assertThat(step.resolveTopics("broadcast")).hasSize(3);
        assertThat(step.resolveTopics("single")).hasSize(1);
    }
}
