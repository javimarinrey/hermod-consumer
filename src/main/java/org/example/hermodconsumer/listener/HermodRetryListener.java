package org.example.hermodconsumer.listener;

import java.time.Duration;
import java.time.Instant;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.example.hermodconsumer.config.HermodProperties;
import org.example.hermodconsumer.error.MessageRejectedException;
import org.example.hermodconsumer.error.ServiceUnavailableException;
import org.example.hermodconsumer.service.MessageForwarder;
import org.example.hermodconsumer.service.MessagePublisher;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import static org.example.hermodconsumer.service.MessagePublisher.header;


@Slf4j
@Component
public class HermodRetryListener {

    private final MessageForwarder forwarder;
    private final MessagePublisher publisher;
    private final HermodProperties props;

    public HermodRetryListener(MessageForwarder forwarder, MessagePublisher publisher, HermodProperties props) {
        this.forwarder = forwarder;
        this.publisher = publisher;
        this.props = props;
    }

    // Un hilo por particion: la espera de 10 min no bloquea la de 1 min
    @KafkaListener(topics = "${hermod.retry-topic}", groupId = "hermod-retry",
            concurrency = "${hermod.retry-concurrency}")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        long notBefore = Long.parseLong(header(record, MessagePublisher.NOT_BEFORE, "0"));
        Duration wait = Duration.between(Instant.now(), Instant.ofEpochMilli(notBefore));
        if (wait.isPositive()) {
            ack.nack(wait); // pausa el consumidor y vuelve a entregar este mensaje despues
            return;
        }

        String messageId = header(record, MessagePublisher.MESSAGE_ID,
                record.topic() + "-" + record.partition() + "-" + record.offset());
        int attempt = Integer.parseInt(header(record, MessagePublisher.ATTEMPT, "1"));
        try {
            forwarder.forward(record.value(), messageId);
            log.info("[{}] entregado en el reintento {}", messageId, attempt);
        }
        catch (ServiceUnavailableException e) {
            if (attempt < props.maxRetries()) {
                log.warn("[{}] {} -> retry {}", messageId, e.getMessage(), attempt + 1);
                publisher.toRetry(record, messageId, attempt + 1, e.getMessage());
            }
            else {
                log.error("[{}] {} -> DLT, reintentos agotados", messageId, e.getMessage());
                publisher.toDlt(record, messageId, e.getMessage(), MessagePublisher.UNAVAILABLE);
            }
        }
        catch (MessageRejectedException e) {
            log.error("[{}] {} -> DLT", messageId, e.getMessage());
            publisher.toDlt(record, messageId, e.getMessage(), MessagePublisher.REJECTED);
        }
        ack.acknowledge();
    }
}

