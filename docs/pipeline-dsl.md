# Pipeline DSL Reference

## Overview

Pipelines are defined using `AiKafkaBuilder`, a fluent builder that is auto-configured as a Spring bean. Each call returns `this`, so methods can be chained. Calling `.build()` produces an immutable `AiKafkaPipeline` record that the starter's engine registers as a `@KafkaListener` and wires to the processing logic.

```java
@Bean
public AiKafkaPipeline myPipeline(AiKafkaBuilder builder) {
    return builder
            .consume(...)
            .process(...)
            .routeTo(...)
            .onError(...)
            .build();
}
```

Static factory methods (`retry`, `dlq`, `fallback`) live on `AiKafkaBuilder` and are typically imported statically:

```java
import static com.example.aikafka.pipeline.AiKafkaBuilder.dlq;
import static com.example.aikafka.pipeline.AiKafkaBuilder.fallback;
import static com.example.aikafka.pipeline.AiKafkaBuilder.retry;
```

---

## Source Methods

### `.consume(topic, type)`

Registers a single Kafka topic as the pipeline input.

| Parameter | Type | Description |
|-----------|------|-------------|
| `topic` | `String` | Kafka topic name to consume from |
| `type` | `Class<?>` | Java type the JSON payload is deserialized into |

```java
.consume("tickets.raw", Ticket.class)
.consume("events.raw", String.class)  // plain string payload
```

The starter registers a `@KafkaListener` with JSON deserialization configured automatically.

---

### `.consumeMultiple(topics, type)`

Registers multiple Kafka topics with the same input type. All topics feed into the same processing pipeline.

| Parameter | Type | Description |
|-----------|------|-------------|
| `topics` | `List<String>` | Kafka topic names to consume from |
| `type` | `Class<?>` | Shared Java type for all topic payloads |

```java
.consumeMultiple(List.of("tickets.urgent", "tickets.normal"), RoutedTicket.class)
```

Use this instead of defining separate pipelines when two topics carry the same message shape and require identical processing.

---

## Processing Methods

### `.process(ai -> ai.chat(promptName))`

Adds an AI chat step that sends the current pipeline value to a language model using the named prompt template. Returns the raw `String` response from the model.

| Parameter | Type | Description |
|-----------|------|-------------|
| `ai` | `AiProcessSpec` | Lambda argument — call `.chat()` on it |
| `promptName` | `String` | Filename (without extension) of a `.st` file under `src/main/resources/prompts/` |

```java
.process(ai -> ai.chat("summarize"))
```

The prompt template file receives `{input}` as the only variable, replaced with the current message's `toString()`. The step produces a `String` output passed to the next step.

---

### `.process(ai -> ai.chat(promptName, OutputType.class))`

Same as above, but instructs Spring AI to deserialize the model's JSON response into a strongly-typed Java object using `ChatClient.call().entity(Class)`.

| Parameter | Type | Description |
|-----------|------|-------------|
| `promptName` | `String` | `.st` template name |
| `OutputType.class` | `Class<T>` | Target type for structured output deserialization |

```java
.process(ai -> ai.chat("classify-ticket", ClassifiedTicket.class))
```

The model must return valid JSON matching `OutputType`. Define `OutputType` as a `record` or POJO. Spring AI handles the deserialization.

Multiple `.process()` calls can be chained — each step receives the output of the previous one:

```java
.process(ai -> ai.chat("draft-response", DraftResponse.class))
.process(ai -> ai.chat("quality-check", QualityCheckedResponse.class))
```

---

## Filter Method

### `.filter(predicate)`

Adds a filter step. If the predicate returns `false`, the message is dropped and processing stops — nothing is published to any output topic.

| Parameter | Type | Description |
|-----------|------|-------------|
| `predicate` | `Predicate<T>` | Returns `true` to continue, `false` to drop |

```java
.filter((Ticket ticket) -> ticket.body() != null && !ticket.body().isBlank())
```

The generic type `T` is inferred from the predicate. Only one filter is supported per pipeline (the last `.filter()` call wins if called multiple times).

---

## Routing Methods

### `.routeTo(topic)`

Static routing: publishes the pipeline result to a fixed Kafka topic.

| Parameter | Type | Description |
|-----------|------|-------------|
| `topic` | `String` | Destination Kafka topic name |

```java
.routeTo("tickets.classified")
```

---

### `.routeTo(function)`

Dynamic routing: the routing function receives the current pipeline value and returns the topic name to publish to. Use a switch expression for clean multi-branch routing.

| Parameter | Type | Description |
|-----------|------|-------------|
| `function` | `Function<T, String>` | Maps the message to a topic name |

The type parameter `T` must be specified explicitly when the compiler cannot infer it from context:

```java
.<RoutedTicket>routeTo(ticket -> switch (ticket.priority()) {
    case URGENT      -> "tickets.urgent";
    case NORMAL      -> "tickets.normal";
    case AUTO_RESOLVE -> "tickets.auto";
})
```

Either `.routeTo(topic)` or `.routeTo(function)` is required — `.build()` throws `IllegalStateException` if neither is present. Providing both is also valid; the dynamic route takes precedence at runtime.

---

### `.fanOut(function)`

Publishes a copy of the result to additional topics in parallel, alongside the main route defined by `.routeTo()`.

| Parameter | Type | Description |
|-----------|------|-------------|
| `function` | `Function<T, List<String>>` | Maps the message to a list of additional topic names |

```java
.routeTo("tickets.classified")
.fanOut(ticket -> List.of("audit.events", "analytics.ingest"))
```

The message is sent to all fan-out topics plus the main `routeTo` destination. Fan-out and dynamic routing can be combined.

---

## Error Handling Methods

Error handlers are declared with `.onError(ErrorSpec)` where `ErrorSpec` is produced by the three static factory methods: `retry()`, `dlq()`, and `fallback()`.

### `.onError(retry(count, backoff))`

Configures retry behavior for transient failures (AI call errors, serialization issues, transient Kafka errors).

| Parameter | Type | Description |
|-----------|------|-------------|
| `count` | `int` | Maximum number of retry attempts |
| `backoff` | `Duration` | Initial backoff duration |

The backoff multiplier is always `2.0` (exponential). The initial backoff duration and multiplier defaults can be overridden globally via `spring.ai-kafka.error.backoff-initial` and `spring.ai-kafka.error.backoff-multiplier`.

```java
.onError(retry(3, Duration.ofSeconds(1)))
// Retries at: 1s, 2s, 4s — then proceeds to DLQ or fallback
```

Defaults (when `.onError(retry(...))` is not called): 3 retries, 1s initial backoff, 2.0 multiplier — sourced from `AiKafkaProperties.Error`.

---

### `.onError(dlq(topic))`

Publishes the original message to a dead letter topic after all retries are exhausted.

| Parameter | Type | Description |
|-----------|------|-------------|
| `topic` | `String` | DLQ Kafka topic name |

```java
.onError(dlq("tickets.raw.dlq"))
```

If `.onError(dlq(...))` is not called, the DLQ topic is auto-derived by appending `spring.ai-kafka.error.dlq-suffix` (default: `.dlq`) to the input topic name.

DLQ messages carry these headers for diagnostics:

| Header | Content |
|--------|---------|
| `x-error-type` | Fully-qualified exception class name |
| `x-error-message` | Exception message, or `"unknown"` if null |
| `x-original-topic` | Source topic the message was consumed from |
| `x-retry-count` | Number of retries attempted before DLQ |
| `x-timestamp` | ISO-8601 UTC timestamp of the failure |

---

### `.onError(fallback(ai -> ai.chat(...)))`

Registers a fallback AI step that runs when processing fails after all retries are exhausted, before the message goes to the DLQ. Uses a simpler or lower-cost prompt as a last resort.

| Parameter | Type | Description |
|-----------|------|-------------|
| `ai` | `AiProcessSpec` | Same lambda API as `.process()` |

```java
.onError(fallback(ai -> ai.chat("simple-draft-response", DraftResponse.class)))
.onError(dlq("responses.dlq"))
```

If the fallback itself fails, the message proceeds to the DLQ (if configured).

---

## Error Chain Order

Multiple `.onError()` calls on the same pipeline are evaluated in declaration order:

1. `retry` — attempt up to N times with exponential backoff
2. `fallback` — try an alternative AI step
3. `dlq` — send to dead letter topic

The recommended order matches this cascade:

```java
.onError(retry(3, Duration.ofSeconds(1)))
.onError(fallback(ai -> ai.chat("simple-response", MyType.class)))
.onError(dlq("my-topic.dlq"))
```

---

## Optional: `.name(pipelineName)`

Assigns a human-readable name to the pipeline. Used in logs, metrics, and traces.

| Parameter | Type | Description |
|-----------|------|-------------|
| `pipelineName` | `String` | Pipeline identifier |

```java
.name("classify-pipeline")
```

If not set, the name defaults to `{inputTopic}-pipeline`.

---

## `.build()`

Finalizes and returns an immutable `AiKafkaPipeline` record.

Validation rules:
- `.consume()` or `.consumeMultiple()` must have been called — otherwise throws `IllegalStateException: Pipeline must have a consume() input topic defined`
- `.routeTo()` (static or dynamic) must have been called — otherwise throws `IllegalStateException: Pipeline must have an output: call routeTo(topic) or routeTo(function)`

All unset error config fields are resolved against `spring.ai-kafka.error.*` defaults at build time.

---

## Complete Examples

### 1. Simple: consume → process → produce

Minimal pipeline with no error customization (uses global defaults).

```java
@Bean
public AiKafkaPipeline summarizePipeline(AiKafkaBuilder builder) {
    return builder
            .consume("messages.raw", String.class)
            .process(ai -> ai.chat("summarize"))
            .routeTo("messages.summarized")
            .build();
}
```

---

### 2. Multi-step with dynamic routing

Two chained AI steps and a switch-based router.

```java
@Bean
public AiKafkaPipeline routePipeline(AiKafkaBuilder builder) {
    return builder
            .consume("tickets.classified", ClassifiedTicket.class)
            .process(ai -> ai.chat("route-ticket", RoutedTicket.class))
            .<RoutedTicket>routeTo(ticket -> switch (ticket.priority()) {
                case URGENT       -> "tickets.urgent";
                case NORMAL       -> "tickets.normal";
                case AUTO_RESOLVE -> "tickets.auto";
            })
            .onError(retry(3, Duration.ofSeconds(2)))
            .onError(dlq("tickets.classified.dlq"))
            .build();
}
```

---

### 3. Full: filter + multi-step + fan-out + fallback + retry + DLQ

```java
@Bean
public AiKafkaPipeline fullPipeline(AiKafkaBuilder builder) {
    return builder
            .name("draft-response-pipeline")
            .consumeMultiple(List.of("tickets.urgent", "tickets.normal"), RoutedTicket.class)
            .filter((RoutedTicket t) -> t.subject() != null)
            .process(ai -> ai.chat("draft-response", DraftResponse.class))
            .process(ai -> ai.chat("quality-check", QualityCheckedResponse.class))
            .routeTo("responses.draft")
            .fanOut(response -> List.of("audit.events", "analytics.responses"))
            .onError(retry(3, Duration.ofSeconds(1)))
            .onError(fallback(ai -> ai.chat("simple-draft-response", DraftResponse.class)))
            .onError(dlq("responses.dlq"))
            .build();
}
```

Processing order at runtime:
1. Consume from `tickets.urgent` or `tickets.normal`
2. Drop message if `subject` is null (filter)
3. Call `draft-response` prompt → `DraftResponse`
4. Call `quality-check` prompt → `QualityCheckedResponse`
5. Publish to `responses.draft` (main route)
6. Publish copies to `audit.events` and `analytics.responses` (fan-out)
7. On failure: retry up to 3 times with exponential backoff
8. If retries exhausted: try `simple-draft-response` fallback
9. If fallback fails: send to `responses.dlq` with error headers
