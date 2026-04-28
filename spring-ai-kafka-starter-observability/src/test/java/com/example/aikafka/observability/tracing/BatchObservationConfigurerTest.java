package com.example.aikafka.observability.tracing;

import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;

import static org.assertj.core.api.Assertions.assertThat;

class BatchObservationConfigurerTest {

    private final BatchObservationConfigurer configurer = new BatchObservationConfigurer();

    @Test
    void enablesObservationOnConcurrentKafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        Object result = configurer.postProcessAfterInitialization(factory, "kafkaListenerContainerFactory");

        assertThat(result).isSameAs(factory);
        assertThat(factory.getContainerProperties().isObservationEnabled()).isTrue();
    }

    @Test
    void doesNotModifyNonKafkaFactoryBeans() {
        Object someBean = new Object();

        Object result = configurer.postProcessAfterInitialization(someBean, "someBean");

        assertThat(result).isSameAs(someBean);
    }
}
