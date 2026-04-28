package com.example.aikafka.pipeline.step;

public interface PipelineStep<I, O> {
    O execute(I input);
    String name();
}
