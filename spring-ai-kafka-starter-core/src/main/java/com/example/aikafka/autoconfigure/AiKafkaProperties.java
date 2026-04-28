package com.example.aikafka.autoconfigure;

import org.springframework.boot.context.properties.ConfigurationProperties;
import java.time.Duration;

@ConfigurationProperties(prefix = "spring.ai-kafka")
public class AiKafkaProperties {

    private final Consumer consumer = new Consumer();
    private final Producer producer = new Producer();
    private final Error error = new Error();
    private final Processing processing = new Processing();
    private final Idempotency idempotency = new Idempotency();
    private final Json json = new Json();

    public Consumer getConsumer() { return consumer; }
    public Producer getProducer() { return producer; }
    public Error getError() { return error; }
    public Processing getProcessing() { return processing; }
    public Idempotency getIdempotency() { return idempotency; }
    public Json getJson() { return json; }

    public static class Consumer {
        private String groupIdPrefix = "ai-kafka";
        private int concurrency = 3;
        private String autoOffsetReset = "earliest";
        private int maxPollRecords = 3;
        private int maxPollIntervalMs = 120_000;

        public String getGroupIdPrefix() { return groupIdPrefix; }
        public void setGroupIdPrefix(String v) { this.groupIdPrefix = v; }
        public int getConcurrency() { return concurrency; }
        public void setConcurrency(int v) { this.concurrency = v; }
        public String getAutoOffsetReset() { return autoOffsetReset; }
        public void setAutoOffsetReset(String v) { this.autoOffsetReset = v; }
        public int getMaxPollRecords() { return maxPollRecords; }
        public void setMaxPollRecords(int v) { this.maxPollRecords = v; }
        public int getMaxPollIntervalMs() { return maxPollIntervalMs; }
        public void setMaxPollIntervalMs(int v) { this.maxPollIntervalMs = v; }
    }

    public static class Producer {
        private String compressionType = "lz4";
        public String getCompressionType() { return compressionType; }
        public void setCompressionType(String v) { this.compressionType = v; }
    }

    public static class Error {
        private String dlqSuffix = ".dlq";
        private int maxRetries = 3;
        private Duration backoffInitial = Duration.ofSeconds(1);
        private double backoffMultiplier = 2.0;

        public String getDlqSuffix() { return dlqSuffix; }
        public void setDlqSuffix(String v) { this.dlqSuffix = v; }
        public int getMaxRetries() { return maxRetries; }
        public void setMaxRetries(int v) { this.maxRetries = v; }
        public Duration getBackoffInitial() { return backoffInitial; }
        public void setBackoffInitial(Duration v) { this.backoffInitial = v; }
        public double getBackoffMultiplier() { return backoffMultiplier; }
        public void setBackoffMultiplier(double v) { this.backoffMultiplier = v; }
    }

    public static class Processing {
        private int maxConcurrentAiCalls = 10;
        public int getMaxConcurrentAiCalls() { return maxConcurrentAiCalls; }
        public void setMaxConcurrentAiCalls(int v) { this.maxConcurrentAiCalls = v; }
    }

    public static class Idempotency {
        private boolean enabled = true;
        private String store = "in-memory";
        private Duration ttl = Duration.ofHours(1);

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean v) { this.enabled = v; }
        public String getStore() { return store; }
        public void setStore(String v) { this.store = v; }
        public Duration getTtl() { return ttl; }
        public void setTtl(Duration v) { this.ttl = v; }
    }

    public static class Json {
        private String trustedPackages = "*";
        private boolean includeTypeHeaders = true;

        public String getTrustedPackages() { return trustedPackages; }
        public void setTrustedPackages(String v) { this.trustedPackages = v; }
        public boolean isIncludeTypeHeaders() { return includeTypeHeaders; }
        public void setIncludeTypeHeaders(boolean v) { this.includeTypeHeaders = v; }
    }
}
