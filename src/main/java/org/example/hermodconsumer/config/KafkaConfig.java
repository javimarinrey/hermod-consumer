package org.example.hermodconsumer.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin.NewTopics;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration(proxyBeanMethods = false)
public class KafkaConfig {

    /** Crea los topics que no existan (y amplia particiones si faltan). */
    @Bean
    NewTopics hermodTopics(HermodProperties props) {
        return new NewTopics(
                topic(props.topic(), 3),
                topic(props.retryTopic(), props.maxRetries()), // una particion por espera
                TopicBuilder.name(props.dltTopic()).partitions(1).replicas(1)
                        .config(TopicConfig.RETENTION_MS_CONFIG, "-1") // no caducan
                        .build());
    }

    /**
     * Fallos inesperados (p. ej. no se puede publicar en Kafka): se reintenta sin limite.
     * El valor por defecto descarta el mensaje tras 10 intentos.
     */
    @Bean
    DefaultErrorHandler kafkaErrorHandler() {
        return new DefaultErrorHandler(new FixedBackOff(5_000L, FixedBackOff.UNLIMITED_ATTEMPTS));
    }

    private static NewTopic topic(String name, int partitions) {
        return TopicBuilder.name(name).partitions(partitions).replicas(1).build();
    }
}