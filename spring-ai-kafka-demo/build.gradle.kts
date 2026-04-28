plugins {
    id("org.springframework.boot")
}

dependencies {
    implementation(project(":spring-ai-kafka-starter-core"))
    implementation(project(":spring-ai-kafka-starter-observability"))
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.ai:spring-ai-starter-model-ollama")
    // Swap to OpenAI if preferred:
    // implementation("org.springframework.ai:spring-ai-starter-model-openai")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.testcontainers:kafka:${property("testcontainersVersion")}")
    testImplementation("org.testcontainers:junit-jupiter:${property("testcontainersVersion")}")
    testImplementation("org.wiremock:wiremock-standalone:${property("wiremockVersion")}")
}
