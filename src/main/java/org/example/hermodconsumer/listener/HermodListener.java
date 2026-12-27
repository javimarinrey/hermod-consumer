package org.example.hermodconsumer.listener;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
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
public class HermodListener {

    private final MessageForwarder forwarder;
    private final MessagePublisher publisher;

    public HermodListener(MessageForwarder forwarder, MessagePublisher publisher) {
        this.forwarder = forwarder;
        this.publisher = publisher;
    }

    @KafkaListener(topics = "${hermod.topic}", groupId = "hermod-main", concurrency = "3")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        // Si viene de la DLT conserva su id original
        String messageId = header(record, MessagePublisher.MESSAGE_ID,
                record.topic() + "-" + record.partition() + "-" + record.offset());
        try {
            forwarder.forward(record.value(), messageId);
            log.info("[{}] entregado", messageId);
        }
        catch (ServiceUnavailableException e) {
            log.warn("[{}] {} -> retry 1", messageId, e.getMessage());
            publisher.toRetry(record, messageId, 1, e.getMessage());
        }
        catch (MessageRejectedException e) {
            log.error("[{}] {} -> DLT", messageId, e.getMessage());
            publisher.toDlt(record, messageId, e.getMessage(), MessagePublisher.REJECTED);
        }
        ack.acknowledge();
    }
}
