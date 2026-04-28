package com.example.aikafka.pipeline;

import com.example.aikafka.pipeline.step.FanOutStep;
import com.example.aikafka.pipeline.step.FilterStep;
import com.example.aikafka.pipeline.step.PipelineStep;
import com.example.aikafka.pipeline.step.RouteStep;

import java.util.List;

public record AiKafkaPipeline(
        String name,
        String inputTopic,
        List<String> inputTopics,
        Class<?> inputType,
        String outputTopic,
        RouteStep<?> dynamicRoute,
        FanOutStep<?> fanOut,
        FilterStep<?> filter,
        List<PipelineStep<Object, Object>> steps,
        ErrorConfig errorConfig
) {
    public record ErrorConfig(
            int maxRetries,
            long backoffInitialMs,
            double backoffMultiplier,
            String dlqTopic,
            PipelineStep<Object, Object> fallbackStep
    ) {}
}
