package com.example.aikafka.pipeline.step;

import java.util.List;
import java.util.function.Function;

public class FanOutStep<T> {

    private final Function<T, List<String>> topicsFunction;

    public FanOutStep(Function<T, List<String>> topicsFunction) {
        this.topicsFunction = topicsFunction;
    }

    public List<String> resolveTopics(T input) {
        return topicsFunction.apply(input);
    }
}
