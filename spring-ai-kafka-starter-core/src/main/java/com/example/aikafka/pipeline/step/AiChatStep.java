package com.example.aikafka.pipeline.step;

import org.springframework.ai.chat.client.ChatClient;

import java.util.function.Function;

public class AiChatStep implements PipelineStep<Object, Object> {

    private final String promptName;
    private final Class<?> outputType;
    private final ChatClient chatClient;
    private final Function<String, String> promptResolver;

    public AiChatStep(String promptName, Class<?> outputType, ChatClient chatClient,
                      Function<String, String> promptResolver) {
        this.promptName = promptName;
        this.outputType = outputType;
        this.chatClient = chatClient;
        this.promptResolver = promptResolver;
    }

    @Override
    public Object execute(Object input) {
        String promptTemplate = promptResolver.apply(promptName);
        String userMessage = promptTemplate.replace("{input}", input.toString());

        var spec = chatClient.prompt()
                .user(userMessage)
                .call();

        if (outputType != null) {
            return spec.entity(outputType);
        }
        return spec.content();
    }

    @Override
    public String name() {
        return "ai-chat:" + promptName;
    }
}
