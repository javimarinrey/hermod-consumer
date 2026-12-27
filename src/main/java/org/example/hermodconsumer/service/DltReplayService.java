package org.example.hermodconsumer.service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.example.hermodconsumer.config.HermodProperties;
import org.example.hermodconsumer.model.DltMessage;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;

import static org.example.hermodconsumer.service.MessagePublisher.header;

/** Operaciones manuales sobre HERMOD-dlt: consultar, reenviar y eliminar. */
@Slf4j
@Service
public class DltReplayService {

    private final ConsumerFactory<String, String> consumerFactory;
    private final KafkaAdmin kafkaAdmin;
    private final MessagePublisher publisher;
    private final HermodProperties props;

    public DltReplayService(ConsumerFactory<String, String> consumerFactory, KafkaAdmin kafkaAdmin,
                            MessagePublisher publisher, HermodProperties props) {
        this.consumerFactory = consumerFactory;
        this.kafkaAdmin = kafkaAdmin;
        this.publisher = publisher;
        this.props = props;
    }

    /** Mueve a HERMOD todo lo pendiente. @return mensajes reenviados */
    public synchronized int replay() {
        AtomicInteger sent = new AtomicInteger();
        drain(record -> {
            publisher.toMain(record);
            sent.incrementAndGet();
        });
        return sent.get();
    }

    /** Mensajes rechazados (JSON invalido o 4xx). Solo consulta. */
    public List<DltMessage> rejected() {
        List<DltMessage> found = new ArrayList<>();
        try (Consumer<String, String> consumer = consumerFactory.createConsumer("hermod-dlt-replay", "dlt-list")) {
            readToEnd(consumer, record -> {
                if (isRejected(record)) {
                    found.add(toDltMessage(record));
                }
            });
        }
        return found;
    }

    /** Elimina los rechazados y conserva el resto. @return los mensajes eliminados */
    public synchronized List<DltMessage> discardRejected() {
        List<DltMessage> discarded = new ArrayList<>();
        drain(record -> {
            if (isRejected(record)) {
                DltMessage message = toDltMessage(record);
                log.warn("[{}] eliminado de la DLT: {}", message.id(), message.error());
                discarded.add(message);
            }
            else {
                publisher.keepInDlt(record); // Kafka solo borra por el principio: se vuelve a guardar al final
            }
        });
        return discarded;
    }

    /** Procesa y vacia lo que hay ahora en la DLT, confirmando mensaje a mensaje. */
    private void drain(java.util.function.Consumer<ConsumerRecord<String, String>> action) {
        try (Consumer<String, String> consumer = consumerFactory.createConsumer("hermod-dlt-replay", "dlt-drain")) {
            Map<TopicPartition, Long> end = readToEnd(consumer, record -> {
                action.accept(record);
                consumer.commitSync(Map.of(new TopicPartition(record.topic(), record.partition()),
                        new OffsetAndMetadata(record.offset() + 1)));
            });
            deleteProcessed(end);
        }
    }

    /** El limite se fija al empezar: lo que entre despues queda para la siguiente vez. */
    private Map<TopicPartition, Long> readToEnd(Consumer<String, String> consumer,
                                                java.util.function.Consumer<ConsumerRecord<String, String>> action) {
        List<TopicPartition> partitions = partitions(consumer);
        consumer.assign(partitions);
        Map<TopicPartition, Long> end = new HashMap<>(consumer.endOffsets(partitions));
        while (partitions.stream().anyMatch(tp -> consumer.position(tp) < end.get(tp))) {
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofSeconds(1))) {
                if (record.offset() < end.get(new TopicPartition(record.topic(), record.partition()))) {
                    action.accept(record);
                }
            }
        }
        return end;
    }

    private static boolean isRejected(ConsumerRecord<String, String> record) {
        return MessagePublisher.REJECTED.equals(header(record, MessagePublisher.REASON, ""));
    }

    private static DltMessage toDltMessage(ConsumerRecord<String, String> record) {
        return new DltMessage(header(record, MessagePublisher.MESSAGE_ID, ""),
                header(record, MessagePublisher.ERROR, ""), record.value());
    }

    /** Mensajes de la DLT sin reenviar. Solo consulta: no consume nada. */
    public long pending() {
        try (Consumer<String, String> consumer = consumerFactory.createConsumer("hermod-dlt-replay", "dlt-pending")) {
            List<TopicPartition> partitions = partitions(consumer);
            consumer.assign(partitions);
            Map<TopicPartition, Long> begin = consumer.beginningOffsets(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            return partitions.stream()
                    .mapToLong(tp -> end.get(tp) - Math.max(consumer.position(tp), begin.get(tp)))
                    .sum();
        }
    }

    private List<TopicPartition> partitions(Consumer<?, ?> consumer) {
        return consumer.partitionsFor(props.dltTopic()).stream()
                .map(p -> new TopicPartition(p.topic(), p.partition()))
                .toList();
    }

    /** Vacia de la DLT lo ya procesado, para no repetirlo si caduca el offset del grupo. */
    private void deleteProcessed(Map<TopicPartition, Long> end) {
        Map<TopicPartition, RecordsToDelete> toDelete = new HashMap<>();
        end.forEach((tp, offset) -> toDelete.put(tp, RecordsToDelete.beforeOffset(offset)));
        try (Admin admin = Admin.create(kafkaAdmin.getConfigurationProperties())) {
            admin.deleteRecords(toDelete).all().get();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Procesados, pero no borrados de la DLT", e);
        }
        catch (ExecutionException e) {
            throw new IllegalStateException("Procesados, pero no borrados de la DLT", e);
        }
    }
}
