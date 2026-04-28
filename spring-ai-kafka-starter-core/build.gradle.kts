plugins {
    `java-library`
}

dependencies {
    api("org.springframework.boot:spring-boot-autoconfigure")
    api("org.springframework.kafka:spring-kafka")
    api("org.springframework.ai:spring-ai-model")
    api("org.springframework.ai:spring-ai-client-chat")
    api("com.fasterxml.jackson.core:jackson-databind")

    compileOnly("org.springframework.boot:spring-boot-starter-data-redis")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.springframework.boot:spring-boot-starter-web")
    testImplementation("org.springframework.ai:spring-ai-starter-model-openai")
    testImplementation("org.springframework.kafka:spring-kafka-test")
    testImplementation("org.testcontainers:kafka:${property("testcontainersVersion")}")
    testImplementation("org.testcontainers:junit-jupiter:${property("testcontainersVersion")}")
    testImplementation("org.wiremock:wiremock-standalone:${property("wiremockVersion")}")
}
