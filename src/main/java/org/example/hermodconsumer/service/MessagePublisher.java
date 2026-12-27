package org.example.hermodconsumer.service;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;


import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.example.hermodconsumer.config.HermodProperties;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/** Publica en HERMOD-retry y HERMOD-dlt. El JSON no cambia; el estado va en cabeceras. */
@Component
public class MessagePublisher {

    public static final String MESSAGE_ID = "hermod-message-id";
    public static final String ATTEMPT = "hermod-attempt";
    public static final String NOT_BEFORE = "hermod-not-before";
    public static final String ERROR = "hermod-error";
    public static final String REASON = "hermod-reason";
    public static final String REJECTED = "rejected";
    public static final String UNAVAILABLE = "unavailable";

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final HermodProperties props;

    public MessagePublisher(KafkaTemplate<String, String> kafkaTemplate, HermodProperties props) {
        this.kafkaTemplate = kafkaTemplate;
        this.props = props;
    }

    /** @param attempt numero de reintento, desde 1 */
    public void toRetry(ConsumerRecord<String, String> source, String messageId, int attempt, String error) {
        Duration delay = props.retryDelays().get(attempt - 1);
        int partition = attempt - 1; // 0 = 1 min, 1 = 5 min, 2 = 10 min
        var target = new ProducerRecord<>(props.retryTopic(), partition, source.key(), source.value());
        put(target, ATTEMPT, String.valueOf(attempt));
        put(target, NOT_BEFORE, String.valueOf(Instant.now().plus(delay).toEpochMilli()));
        send(target, messageId, error);
    }

    /** @param reason REJECTED o UNAVAILABLE */
    public void toDlt(ConsumerRecord<String, String> source, String messageId, String error, String reason) {
        var target = new ProducerRecord<>(props.dltTopic(), source.key(), source.value());
        put(target, REASON, reason);
        send(target, messageId, error);
    }

    /** Vuelve a guardar en la DLT un mensaje tal cual, con su fecha y sus cabeceras. */
    public void keepInDlt(ConsumerRecord<String, String> source) {
        kafkaTemplate.send(new ProducerRecord<>(props.dltTopic(), null, source.timestamp(),
                source.key(), source.value(), source.headers())).join();
    }

    /** De la DLT a HERMOD: conserva el id y empieza de cero los reintentos. */
    public void toMain(ConsumerRecord<String, String> source) {
        var target = new ProducerRecord<>(props.topic(), source.key(), source.value());
        put(target, MESSAGE_ID, header(source, MESSAGE_ID,
                source.topic() + "-" + source.partition() + "-" + source.offset()));
        kafkaTemplate.send(target).join();
    }

    /** Espera la confirmacion de Kafka: si falla lanza excepcion y el original no se confirma. */
    private void send(ProducerRecord<String, String> target, String messageId, String error) {
        put(target, MESSAGE_ID, messageId);
        put(target, ERROR, error);
        kafkaTemplate.send(target).join();
    }

    private static void put(ProducerRecord<String, String> target, String name, String value) {
        target.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }

    public static String header(ConsumerRecord<?, ?> source, String name, String defaultValue) {
        Header header = source.headers().lastHeader(name);
        return header == null ? defaultValue : new String(header.value(), StandardCharsets.UTF_8);
    }
}
