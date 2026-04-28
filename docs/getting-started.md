# Getting Started

## Prerequisites

- Java 21+
- Docker Desktop (for Kafka + Ollama + observability)
- Gradle or Maven

---

## Step 1: Add Dependencies

**Gradle (Kotlin DSL)**

```kotlin
dependencies {
    implementation("com.example:spring-ai-kafka-starter-core:1.0.0-SNAPSHOT")

    // Choose one AI provider:
    implementation("org.springframework.ai:spring-ai-starter-model-ollama")   // local LLM, no API key
    // implementation("org.springframework.ai:spring-ai-starter-model-openai") // OpenAI alternative

    implementation("org.springframework.boot:spring-boot-starter-web")

    // Optional: Micrometer + OTEL metrics and cost tracking
    // implementation("com.example:spring-ai-kafka-starter-observability:1.0.0-SNAPSHOT")
}
```

**Maven**

```xml
<dependency>
    <groupId>com.example</groupId>
    <artifactId>spring-ai-kafka-starter-core</artifactId>
    <version>1.0.0-SNAPSHOT</version>
</dependency>

<!-- Choose one AI provider: -->
<dependency>
    <groupId>org.springframework.ai</groupId>
    <artifactId>spring-ai-starter-model-ollama</artifactId>
</dependency>
<!-- OpenAI alternative:
<dependency>
    <groupId>org.springframework.ai</groupId>
    <artifactId>spring-ai-starter-model-openai</artifactId>
</dependency>
-->

<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-web</artifactId>
</dependency>
```

---

## Step 2: Start Infrastructure

```bash
docker compose -f docker/docker-compose.yml up -d
```

This starts:

| Service | URL |
|---------|-----|
| Kafka (KRaft mode) | `localhost:9092` |
| Ollama (local LLM) | `localhost:11434` |
| Kafka UI | http://localhost:8080 |
| Grafana + OTEL collector | http://localhost:3000 |

---

## Step 3: Pull a Model

```bash
docker exec -it docker-ollama-1 ollama pull llama3.2
```

If Ollama is running locally (not in Docker), use:

```bash
ollama pull llama3.2
```

---

## Step 4: Create a Prompt Template

Create `src/main/resources/prompts/summarize.st`:

```
You are a summarization assistant.

Input:
{input}

Return a concise one-sentence summary.
```

The filename without extension (`summarize`) becomes the prompt name you pass to `.process()`. The `{input}` placeholder is replaced at runtime with the Kafka message content.

---

## Step 5: Define a Pipeline

```java
import com.example.aikafka.pipeline.AiKafkaBuilder;
import com.example.aikafka.pipeline.AiKafkaPipeline;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

import static com.example.aikafka.pipeline.AiKafkaBuilder.dlq;
import static com.example.aikafka.pipeline.AiKafkaBuilder.retry;

@Configuration
public class MyPipelines {

    @Bean
    public AiKafkaPipeline summarizePipeline(AiKafkaBuilder builder) {
        return builder
                .consume("messages.raw", String.class)
                .process(ai -> ai.chat("summarize"))
                .routeTo("messages.summarized")
                .onError(retry(3, Duration.ofSeconds(1)))
                .onError(dlq("messages.raw.dlq"))
                .build();
    }
}
```

`AiKafkaBuilder` is auto-configured as a Spring bean — inject it directly into your `@Configuration` class.

---

## Step 6: Configure

`src/main/resources/application.yml`:

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
    consumer:
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: "com.example.yourapp.model"

  ai:
    ollama:
      base-url: ${OLLAMA_BASE_URL:http://localhost:11434}
      chat:
        model: ${OLLAMA_MODEL:llama3.2}

  ai-kafka:
    consumer:
      concurrency: 3
    processing:
      max-concurrent-ai-calls: 5
```

For OpenAI instead of Ollama:

```yaml
spring:
  ai:
    openai:
      api-key: ${OPENAI_API_KEY}
```

---

## Step 7: Run

```bash
./gradlew bootRun
```

---

## Step 8: Test It

Send a message to the input topic:

```bash
curl -X POST http://localhost:8080/api/kafka/send \
  -H "Content-Type: application/json" \
  -d '"Hello, I need help with my account password reset."'
```

Or produce directly via Kafka UI at http://localhost:8080 — navigate to your topic and use the "Produce Message" button.

Watch results:

- **Kafka UI** (http://localhost:8080): browse `messages.summarized` to see processed output and `messages.raw.dlq` for any failures.
- **Grafana** (http://localhost:3000): pipeline latency, AI call counts, and token usage (requires `spring-ai-kafka-starter-observability`).

---

## Next Steps

- [Pipeline DSL Reference](pipeline-dsl.md) — all builder methods with parameters and examples
- [Observability Guide](observability.md) — metrics, tracing, and cost tracking
- [Configuration Reference](configuration.md) — full property list with defaults
- [Demo App](../spring-ai-kafka-demo) — four-stage support ticket triage pipeline (classify → route → draft → respond)
