plugins {
    `java-library`
}

dependencies {
    api(project(":spring-ai-kafka-starter-core"))
    api("org.springframework.boot:spring-boot-starter-actuator")
    api("io.micrometer:micrometer-tracing-bridge-otel")
    api("io.opentelemetry:opentelemetry-exporter-otlp")

    // Structured logging
    implementation("net.logstash.logback:logstash-logback-encoder:8.0")

    // Kafka AdminClient for health indicator
    implementation("org.apache.kafka:kafka-clients")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.wiremock:wiremock-standalone:${property("wiremockVersion")}")
}
