package com.example.aikafka.pipeline.step;

import java.util.function.Function;

public class RouteStep<T> {

    private final Function<T, String> routingFunction;

    public RouteStep(Function<T, String> routingFunction) {
        this.routingFunction = routingFunction;
    }

    public String resolve(T input) {
        return routingFunction.apply(input);
    }
}
