package com.example.aikafka.pipeline.step;

import java.util.function.Predicate;

public class FilterStep<T> implements PipelineStep<T, T> {

    private final Predicate<T> predicate;

    public FilterStep(Predicate<T> predicate) {
        this.predicate = predicate;
    }

    @Override
    public T execute(T input) {
        return predicate.test(input) ? input : null;
    }

    @Override
    public String name() {
        return "filter";
    }
}
