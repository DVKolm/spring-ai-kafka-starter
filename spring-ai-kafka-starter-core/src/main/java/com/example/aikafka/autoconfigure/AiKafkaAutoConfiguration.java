package com.example.aikafka.autoconfigure;

import com.example.aikafka.idempotency.IdempotencyStrategy;
import com.example.aikafka.idempotency.InMemoryIdempotencyCache;
import com.example.aikafka.pipeline.AiKafkaBuilder;
import com.example.aikafka.pipeline.AiKafkaPipeline;
import com.example.aikafka.pipeline.AiKafkaPipelineRegistry;
import jakarta.annotation.PreDestroy;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.io.ResourceLoader;
import org.springframework.kafka.core.KafkaTemplate;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

@AutoConfiguration
@ConditionalOnClass({KafkaTemplate.class})
@EnableConfigurationProperties(AiKafkaProperties.class)
public class AiKafkaAutoConfiguration {

    private AiKafkaPipelineRegistry registry;

    @Bean
    @ConditionalOnMissingBean
    public IdempotencyStrategy idempotencyStrategy(AiKafkaProperties properties) {
        return new InMemoryIdempotencyCache(properties.getIdempotency().getTtl());
    }

    @Bean
    @ConditionalOnMissingBean
    public AiKafkaBuilder aiKafkaBuilder(ChatClient.Builder chatClientBuilder,
                                         KafkaTemplate<String, Object> kafkaTemplate,
                                         AiKafkaProperties properties,
                                         ResourceLoader resourceLoader) {
        var chatClient = chatClientBuilder.build();
        return new AiKafkaBuilder(chatClient, kafkaTemplate, properties, promptName -> {
            try {
                var resource = resourceLoader.getResource("classpath:prompts/" + promptName + ".st");
                return resource.getContentAsString(StandardCharsets.UTF_8);
            } catch (IOException e) {
                throw new IllegalArgumentException("Prompt not found: " + promptName, e);
            }
        });
    }

    @Bean
    public AiKafkaPipelineRegistry aiKafkaPipelineRegistry(
            AiKafkaProperties properties,
            KafkaTemplate<String, Object> kafkaTemplate,
            IdempotencyStrategy idempotencyStrategy,
            @Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers,
            List<AiKafkaPipeline> pipelines) {
        registry = new AiKafkaPipelineRegistry(properties, kafkaTemplate, idempotencyStrategy, bootstrapServers);
        pipelines.forEach(registry::register);
        return registry;
    }

    @PreDestroy
    public void shutdown() {
        if (registry != null) {
            registry.stopAll();
        }
    }
}
