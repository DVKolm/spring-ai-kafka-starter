# spring-ai-kafka-starter

Wire a Kafka topic to a Spring AI `ChatClient` and get retry, DLQ, fan-out, and observability — in one fluent builder call.

![Build](https://img.shields.io/badge/build-passing-brightgreen)
![License](https://img.shields.io/badge/license-Apache%202.0-blue)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.4.x-green)
![Java](https://img.shields.io/badge/Java-21+-orange)

---

## Install

**Gradle (Kotlin DSL)**
```kotlin
dependencies {
    implementation("com.example:spring-ai-kafka-starter-core:1.0.0-SNAPSHOT")

    // optional — Micrometer + OTEL metrics
    implementation("com.example:spring-ai-kafka-starter-observability:1.0.0-SNAPSHOT")
}
```

**Maven**
```xml
<dependency>
    <groupId>com.example</groupId>
    <artifactId>spring-ai-kafka-starter-core</artifactId>
    <version>1.0.0-SNAPSHOT</version>
</dependency>

<!-- optional — Micrometer + OTEL metrics -->
<dependency>
    <groupId>com.example</groupId>
    <artifactId>spring-ai-kafka-starter-observability</artifactId>
    <version>1.0.0-SNAPSHOT</version>
</dependency>
```

---

## Minimal Pipeline

```java
@Bean
public AiKafkaPipeline classifyPipeline(AiKafkaBuilder builder) {
    return builder
            .consume("tickets.raw", Ticket.class)
            .process(ai -> ai.chat("classify-ticket", ClassifiedTicket.class))
            .routeTo("tickets.classified")
            .fanOut(ticket -> List.of("audit.events"))
            .onError(retry(3, Duration.ofSeconds(1)))
            .onError(dlq("tickets.raw.dlq"))
            .build();
}
```

---

## What This Handles for You

| What you wrote | What runs behind the scenes |
|---|---|
| `.consume("tickets.raw", Ticket.class)` | Registers a `@KafkaListener` with JSON deserialization |
| `.process(ai -> ai.chat("classify-ticket", ...))` | Loads the named prompt template, calls `ChatClient`, deserializes the structured response |
| `.routeTo("tickets.classified")` | Publishes the result via `KafkaTemplate` |
| `.fanOut(ticket -> List.of("audit.events"))` | Publishes a copy to each derived topic in parallel |
| `.onError(retry(3, Duration.ofSeconds(1)))` | Exponential backoff retry with configurable multiplier |
| `.onError(dlq("tickets.raw.dlq"))` | Publishes failures to the DLQ after retries are exhausted |

---

## Without / With This Starter

| Concern | Without | With |
|---|---|---|
| Kafka listener setup | Manual `@KafkaListener`, container factory config | `.consume(topic, Type.class)` |
| Calling Spring AI | Manual `ChatClient` wiring, prompt loading, response parsing | `.process(ai -> ai.chat("prompt-name", OutputType.class))` |
| Retry on AI failure | Custom `RetryTemplate`, error handler | `.onError(retry(3, Duration.ofSeconds(1)))` |
| Dead-letter queue | Custom `KafkaListenerErrorHandler` + producer config | `.onError(dlq("my-dlq"))` |
| Dynamic routing | Conditional `KafkaTemplate.send()` calls | `.<MyType>routeTo(msg -> msg.priority() == URGENT ? "urgent" : "normal")` |
| Fan-out | Multiple `KafkaTemplate.send()` calls scattered in logic | `.fanOut(msg -> List.of("topic-a", "topic-b"))` |
| Observability | Manual Micrometer instrumentation | Add `spring-ai-kafka-starter-observability` dependency |

---

## Compatibility

| spring-ai-kafka-starter | Spring Boot | Spring AI | Java |
|---|---|---|---|
| 1.0.x | 3.4.x | 1.0.x | 21+ |

---

## Architecture

```mermaid
graph LR
    A[Kafka Topic] --> B[AiKafkaPipeline]
    B --> C[Spring AI ChatClient]
    C --> D{Route}
    D --> E[Output Topic]
    D --> F[DLQ Topic]
    B -.-> G[Micrometer + OTEL]
    G --> H[Grafana]
```

The pipeline engine is registered as a Spring bean. It subscribes to the input topic, runs each `.process()` step in sequence, evaluates the routing rule, and publishes the result. The observability module attaches Micrometer timers and OTEL spans to each step automatically.

---

## Demo Quick-Start

**1. Start infrastructure**
```bash
docker compose -f docker/docker-compose.yml up -d
```

Services started:
- Kafka (KRaft mode) — `localhost:9092`
- Ollama (local LLM) — `localhost:11434`
- Kafka UI — `http://localhost:8080`
- Grafana + OTEL collector — `http://localhost:3000`

**2. Pull a local model and run the demo**
```bash
# Pull a model into Ollama (runs locally, no API key needed)
docker exec -it docker-ollama-1 ollama pull llama3.2

# Run the demo app
./gradlew :spring-ai-kafka-demo:bootRun
```

> **Using OpenAI instead?** Swap `spring-ai-starter-model-ollama` for `spring-ai-starter-model-openai` in `spring-ai-kafka-demo/build.gradle.kts` and set `OPENAI_API_KEY`.

**3. Submit a ticket**
```bash
curl -X POST http://localhost:8081/tickets \
  -H "Content-Type: application/json" \
  -d '{"subject": "Cannot login", "body": "Getting 401 on every request since this morning."}'
```

Watch the ticket flow through four AI pipelines in Kafka UI and trace the spans in Grafana.

---

## Modules

| Module | Purpose |
|---|---|
| `spring-ai-kafka-starter-core` | Builder API, pipeline engine, autoconfiguration, retry/DLQ |
| `spring-ai-kafka-starter-observability` | Micrometer metrics, OTEL tracing, cost tracking per model |
| `spring-ai-kafka-demo` | Four-stage support ticket triage demo (classify → route → draft → respond) |

---

## Key Configuration

```yaml
spring:
  ai-kafka:
    consumer:
      concurrency: 3          # parallel Kafka listener threads per pipeline
      max-poll-records: 3     # records fetched per poll
    processing:
      max-concurrent-ai-calls: 5  # semaphore limit for concurrent ChatClient calls
    error:
      max-retries: 3          # default retries (overridable per pipeline)
      backoff-initial: 1s     # initial backoff duration
      dlq-suffix: ".dlq"      # appended to input topic name when no DLQ topic is set
```

Full property reference: [docs/configuration.md](docs/configuration.md) *(coming soon)*

---

## Documentation

- [Getting Started](docs/getting-started.md)
- [Pipeline DSL Reference](docs/pipeline-dsl.md)
- [Prompt Template Format](docs/prompts.md)
- [Observability Guide](docs/observability.md)
- [Configuration Reference](docs/configuration.md)

---

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). PRs welcome — please open an issue first for non-trivial changes.

---

## License

Apache 2.0 — see [LICENSE](LICENSE).
