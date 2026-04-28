# Configuration Reference

All properties use the `spring.ai-kafka` prefix unless stated otherwise.

## Core Properties

### Consumer

| Property | Type | Default | Description |
|---|---|---|---|
| `spring.ai-kafka.consumer.group-id-prefix` | String | `ai-kafka` | Prefix applied to all Kafka consumer group IDs created by the starter |
| `spring.ai-kafka.consumer.concurrency` | int | `3` | Number of concurrent listener threads per consumer container |
| `spring.ai-kafka.consumer.auto-offset-reset` | String | `earliest` | Kafka `auto.offset.reset` policy (`earliest`, `latest`, `none`) |
| `spring.ai-kafka.consumer.max-poll-records` | int | `3` | Maximum number of records returned in a single `poll()` call |
| `spring.ai-kafka.consumer.max-poll-interval-ms` | int | `120000` | Maximum delay in milliseconds between `poll()` calls before the consumer is considered failed |

### Producer

| Property | Type | Default | Description |
|---|---|---|---|
| `spring.ai-kafka.producer.compression-type` | String | `lz4` | Compression algorithm for produced messages (`none`, `gzip`, `snappy`, `lz4`, `zstd`) |

### Error Handling

| Property | Type | Default | Description |
|---|---|---|---|
| `spring.ai-kafka.error.dlq-suffix` | String | `.dlq` | Suffix appended to the original topic name to form the Dead Letter Queue topic name |
| `spring.ai-kafka.error.max-retries` | int | `3` | Number of retry attempts before a failed message is sent to the DLQ |
| `spring.ai-kafka.error.backoff-initial` | Duration | `1s` | Initial backoff duration between retry attempts (e.g. `1s`, `500ms`) |
| `spring.ai-kafka.error.backoff-multiplier` | double | `2.0` | Multiplier applied to the backoff duration after each failed attempt (exponential backoff) |

### Processing

| Property | Type | Default | Description |
|---|---|---|---|
| `spring.ai-kafka.processing.max-concurrent-ai-calls` | int | `10` | Maximum number of concurrent AI model calls allowed across all listener threads |

### Idempotency

| Property | Type | Default | Description |
|---|---|---|---|
| `spring.ai-kafka.idempotency.enabled` | boolean | `true` | Whether idempotency deduplication is active |
| `spring.ai-kafka.idempotency.store` | String | `in-memory` | Backend store for idempotency keys (`in-memory`; extend with Redis or JDBC as needed) |
| `spring.ai-kafka.idempotency.ttl` | Duration | `1h` | Time-to-live for cached idempotency keys (e.g. `1h`, `30m`) |

### JSON

| Property | Type | Default | Description |
|---|---|---|---|
| `spring.ai-kafka.json.trusted-packages` | String | `*` | Comma-separated list of packages trusted for JSON deserialization. `*` trusts all packages |
| `spring.ai-kafka.json.include-type-headers` | boolean | `true` | Whether to include `__TypeId__` and related Spring Kafka type headers in produced messages |

---

## Observability Properties

All properties use the `spring.ai-kafka.observability` prefix.

| Property | Type | Default | Description |
|---|---|---|---|
| `spring.ai-kafka.observability.enabled` | boolean | `true` | Master switch for all observability instrumentation (metrics, tracing) |
| `spring.ai-kafka.observability.log-prompts` | boolean | `false` | Whether to log the full prompt text sent to the AI model (may expose sensitive data) |
| `spring.ai-kafka.observability.log-completions` | boolean | `false` | Whether to log the full completion text returned by the AI model |

### Cost Tracking

| Property | Type | Default | Description |
|---|---|---|---|
| `spring.ai-kafka.observability.cost.enabled` | boolean | `true` | Whether token cost estimation is calculated and exported as a metric |
| `spring.ai-kafka.observability.cost.prices` | `Map<String, ModelPrice>` | `{}` (empty) | Per-model price map. Key is the model name (e.g. `gpt-4o`). Each entry has `input` and `output` fields representing cost per 1,000 tokens in USD |

**`ModelPrice` fields:**

| Field | Type | Description |
|---|---|---|
| `input` | double | Cost per 1,000 input (prompt) tokens in USD |
| `output` | double | Cost per 1,000 output (completion) tokens in USD |

**Example prices configuration:**

```yaml
spring:
  ai-kafka:
    observability:
      cost:
        enabled: true
        prices:
          gpt-4o:
            input: 0.0025
            output: 0.01
          gpt-4o-mini:
            input: 0.00015
            output: 0.0006
```

---

## Spring AI Properties (provider config)

Spring AI model provider settings are configured separately under the `spring.ai.*` namespace and are not managed by this starter.

- **Ollama**: `spring.ai.ollama.*` — base URL, model selection, request options
- **OpenAI**: `spring.ai.openai.*` — API key, base URL, model, temperature, etc.
- **Other providers**: Azure OpenAI, Vertex AI, Bedrock, etc. follow the same `spring.ai.<provider>.*` pattern

Refer to the [Spring AI documentation](https://docs.spring.io/spring-ai/reference/) for the full property reference for each provider.

---

## Example: Full application.yml

```yaml
spring:
  application:
    name: my-ai-kafka-app

  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
    consumer:
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: "com.example.myapp.model"

  # AI provider — Ollama (local)
  ai:
    ollama:
      base-url: ${OLLAMA_BASE_URL:http://localhost:11434}
      chat:
        model: ${OLLAMA_MODEL:llama3.2}
    # Uncomment for OpenAI:
    # openai:
    #   api-key: ${OPENAI_API_KEY}
    #   base-url: ${OPENAI_BASE_URL:https://api.openai.com}

  # Starter core settings
  ai-kafka:
    consumer:
      group-id-prefix: ai-kafka
      concurrency: 3
      auto-offset-reset: earliest
      max-poll-records: 3
      max-poll-interval-ms: 120000
    producer:
      compression-type: lz4
    error:
      dlq-suffix: .dlq
      max-retries: 3
      backoff-initial: 1s
      backoff-multiplier: 2.0
    processing:
      max-concurrent-ai-calls: 10
    idempotency:
      enabled: true
      store: in-memory
      ttl: 1h
    json:
      trusted-packages: "*"
      include-type-headers: true

  # Observability settings (requires spring-ai-kafka-starter-observability)
  ai-kafka.observability:
    enabled: true
    log-prompts: false
    log-completions: false
    cost:
      enabled: true
      prices:
        gpt-4o:
          input: 0.0025
          output: 0.01
        gpt-4o-mini:
          input: 0.00015
          output: 0.0006

management:
  endpoints:
    web:
      exposure:
        include: health,metrics,prometheus
  tracing:
    sampling:
      probability: 1.0
  otlp:
    tracing:
      endpoint: http://localhost:4317
```
