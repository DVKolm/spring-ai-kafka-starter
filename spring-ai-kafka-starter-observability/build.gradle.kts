plugins {
    `java-library`
}

dependencies {
    api(project(":spring-ai-kafka-starter-core"))
    api("org.springframework.boot:spring-boot-starter-actuator")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
}
