# Observability Guide

## Quick Setup

Add the observability module to your `pom.xml`:

```xml
<dependency>
    <groupId>com.example</groupId>
    <artifactId>spring-ai-kafka-starter-observability</artifactId>
    <version>${project.version}</version>
</dependency>
```

Start the full observability stack (Kafka + Grafana LGTM + Ollama):

```bash
docker compose -f docker/docker-compose.yml up -d
```

Grafana is available at `http://localhost:3000` (no credentials required for the bundled stack).

## What's Auto-Configured

The `AiKafkaObservabilityAutoConfiguration` activates when `MeterRegistry` is on the classpath
and `spring.ai-kafka.observability.enabled` is `true` (default). It registers the following beans:

### Metrics (Micrometer)

#### Spring AI built-in metrics

These are emitted automatically by Spring AI's `ChatClient` instrumentation:

| Metric | Type | Description |
|--------|------|-------------|
| `gen_ai_client_token_usage_total` | Counter | Tokens consumed, tagged by `model` and `token.type` (`input`/`output`) |
| `gen_ai_client_operation_seconds` | Timer | LLM call duration, tagged by `model` and `error` |

#### Pipeline metrics (from the starter)

Emitted by `PipelineMetricsRecorder` throughout the pipeline lifecycle:

| Metric | Type | Tags | Description |
|--------|------|------|-------------|
| `ai.kafka.pipeline.duration` | Timer | `pipeline` | End-to-end processing time per pipeline execution |
| `ai.kafka.pipeline.error` | Counter | `pipeline`, `error.type` | Incremented on any unhandled pipeline exception |
| `ai.kafka.dlq.published` | Counter | `pipeline`, `topic` | Messages sent to the dead-letter queue |
| `ai.kafka.retry.attempts` | Counter | `pipeline`, `attempt` | Retry attempt number on transient failures |
| `ai.kafka.idempotency.cache.hit` | Counter | `pipeline` | Duplicate messages skipped via idempotency cache |

#### Model price info gauge

`ModelPriceInfoContributor` registers a `gen.ai.model.price.info` gauge for each configured
model and price type:

| Metric | Tags | Value |
|--------|------|-------|
| `gen.ai.model.price.info` | `model`, `price.type=input` | Price per 1K input tokens (USD) |
| `gen.ai.model.price.info` | `model`, `price.type=output` | Price per 1K output tokens (USD) |

See [Cost Tracking](#cost-tracking) for how to use these gauges.

### Distributed Tracing

The observability module configures `BatchObservationConfigurer` to fix trace context propagation
for async Kafka listeners. Without this fix, `@KafkaListener` methods start a new trace root
instead of continuing the trace from the producer.

- Trace context is propagated via W3C `traceparent` headers in Kafka message metadata.
- The full trace spans: Kafka consumer receive → pipeline execution → AI call → Kafka producer send.
- Traces are exported via OTLP to the `otel-lgtm` container (ports `4317` gRPC / `4318` HTTP).

Configure the OTLP endpoint in `application.yml`:

```yaml
management:
  otlp:
    tracing:
      endpoint: http://localhost:4318/v1/traces
```

### Health Indicators

Both indicators are registered under Spring Boot Actuator's health endpoint.

#### `/actuator/health/kafka`

`KafkaHealthIndicator` connects to the Kafka broker using `AdminClient` and calls
`describeCluster()` with a 5-second timeout.

Response when healthy:
```json
{
  "status": "UP",
  "details": {
    "clusterId": "MkU3OEVBNTcwNTJENDM2Qk",
    "nodeCount": 1,
    "bootstrapServers": "localhost:9092"
  }
}
```

#### `/actuator/health/aiProvider`

`AiProviderHealthIndicator` performs an HTTP GET to `{spring.ai.openai.base-url}/v1/models`
with a 5-second timeout. A `401 Unauthorized` response is treated as UP (provider is reachable,
auth is expected).

This bean is only registered when `spring.ai.openai.base-url` is set. For Ollama or other
OpenAI-compatible providers, set that property to their base URL.

### Structured Logging

`logstash-logback-encoder` is auto-configured to emit JSON log lines. Each log record includes
`traceId` and `spanId` from MDC, enabling correlation between logs and traces in Grafana.

## Docker Setup

The `docker/docker-compose.yml` includes these observability-relevant services:

| Service | Image | Ports | Purpose |
|---------|-------|-------|---------|
| `otel-lgtm` | `grafana/otel-lgtm:latest` | `3000` (Grafana), `4317` (OTLP gRPC), `4318` (OTLP HTTP) | All-in-one: Prometheus, Loki, Tempo, Grafana |
| `kafka` | `confluentinc/cp-kafka:7.9.0` | `9092` | Kafka broker (KRaft mode, single node) |
| `kafka-ui` | `provectuslabs/kafka-ui:latest` | `8080` | Kafka topic browser |
| `ollama` | `ollama/ollama:latest` | `11434` | Local LLM (OpenAI-compatible API) |

The `otel-lgtm` container mounts the bundled dashboards automatically:

```yaml
volumes:
  - ./grafana/dashboards:/var/lib/grafana/dashboards
  - ./grafana/provisioning:/etc/grafana/provisioning
```

## Grafana Dashboards

Three dashboards are bundled under `docker/grafana/dashboards/`:

| File | Dashboard Name | Purpose |
|------|----------------|---------|
| `ai-pipeline-overview.json` | AI Pipeline Overview | Pipeline throughput, latency (p50/p95/p99), error rate, DLQ depth, retry counts, idempotency cache hit rate |
| `llm-provider-health.json` | LLM Provider Health | Token usage by model, AI provider error rate, estimated cost (via PromQL join), operation latency |
| `kafka-health.json` | Kafka Health | Consumer lag, topic message rates, broker health |

Dashboards are provisioned automatically on container start. No manual import is required.

## Prometheus Alerting Rules

Four alert rules are bundled in two locations:
- As a classpath resource: `spring-ai-kafka-starter-observability/src/main/resources/alerting/prometheus-rules.yml`
- Under `docker/` for direct use with the LGTM stack

| Alert | Severity | Condition | Description |
|-------|----------|-----------|-------------|
| `DLQDepthHigh` | warning | `increase(ai_kafka_dlq_published_total[5m]) > 10` | DLQ receiving more than 10 messages in 5 minutes |
| `AIProviderErrorRate` | critical | AI provider error rate > 10% over 3 minutes | LLM calls failing at high rate |
| `PipelineLatencyHigh` | warning | p95 pipeline duration > 30s over 5 minutes | Pipelines running slower than expected |
| `ConsumerLagHigh` | warning | `spring_kafka_consumer_fetch_manager_records_lag_max > 1000` | Consumer falling behind producers |

## Cost Tracking

Token usage and pricing are separate concerns joined at query time in Prometheus/Grafana:

- **Token counts** are emitted as counters by Spring AI: `gen_ai_client_token_usage_total`
  tagged with `model` and `token.type` (`input` or `output`).
- **Prices** are stored as Micrometer gauges: `gen.ai.model.price.info` tagged with `model`
  and `price.type` (`input` or `output`), value = USD per 1,000 tokens.
- **Estimated cost** is computed in PromQL at query time by joining both series on the `model` label.

Example PromQL for estimated cost:

```promql
(
  increase(gen_ai_client_token_usage_total{token_type="input"}[1h]) / 1000
  * on(model) group_left()
  gen_ai_model_price_info{price_type="input"}
)
+
(
  increase(gen_ai_client_token_usage_total{token_type="output"}[1h]) / 1000
  * on(model) group_left()
  gen_ai_model_price_info{price_type="output"}
)
```

### Configure Prices in application.yml

```yaml
spring:
  ai-kafka:
    observability:
      cost:
        enabled: true
        prices:
          gpt-4o:
            input: 0.0025   # USD per 1K input tokens
            output: 0.01    # USD per 1K output tokens
          gpt-4o-mini:
            input: 0.00015
            output: 0.0006
          llama3.2:
            input: 0.0
            output: 0.0
```

The map key is the model name as reported by the LLM provider (i.e., the value of the `model`
tag on `gen_ai_client_token_usage_total`).

### Update Prices Without Redeployment

Because prices are `Gauge` values backed by the properties object, updating them requires a
restart or a dynamic config refresh. For zero-downtime price updates:

1. Expose the properties via Spring Cloud Config or a config map.
2. Trigger a `/actuator/refresh` (requires `spring-cloud-starter-config` and `@RefreshScope`
   on the `ModelPriceInfoContributor` bean).

Alternatively, since prices only affect Grafana query results and are not written to the time
series database as historical data, you can simply update the gauge values and all historical
charts will automatically reflect the new prices on next load.

## Configuration

All observability properties are documented in [configuration.md](configuration.md).
Key prefix: `spring.ai-kafka.observability`.

| Property | Default | Description |
|----------|---------|-------------|
| `spring.ai-kafka.observability.enabled` | `true` | Enable/disable the entire observability module |
| `spring.ai-kafka.observability.log-prompts` | `false` | Log the full prompt text sent to the LLM |
| `spring.ai-kafka.observability.log-completions` | `false` | Log the full completion returned by the LLM |
| `spring.ai-kafka.observability.cost.enabled` | `true` | Enable model price gauge registration |
| `spring.ai-kafka.observability.cost.prices.<model>.input` | — | Price per 1K input tokens for this model |
| `spring.ai-kafka.observability.cost.prices.<model>.output` | — | Price per 1K output tokens for this model |
