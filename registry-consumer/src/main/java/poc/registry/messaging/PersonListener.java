package poc.registry.messaging;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import poc.registry.acl.InvalidEventException;
import poc.registry.acl.PersonEventTranslator;
import poc.registry.domain.RegistryCommand;
import poc.registry.domain.RegistryService;

@Component
public class PersonListener {

    private static final Logger log = LoggerFactory.getLogger(PersonListener.class);

    private final PersonEventTranslator translator;
    private final RegistryService service;

    public PersonListener(PersonEventTranslator translator, RegistryService service) {
        this.translator = translator;
        this.service = service;
    }

    /**
     * This method is NOT transactional, on purpose: when process() returns, the database commit has
     * already happened. Only then is the offset acknowledged.
     *
     * <p>If the process dies between the commit and the ack, Kafka redelivers the message
     * (at-least-once delivery) and the processed_events table discards it. The reverse order would
     * lose events.
     */
    @KafkaListener(topics = "${registry.topic}")
    public void receive(ConsumerRecord<String, String> msg, Acknowledgment ack) {
        log.info("RECEIVED   {} key={}", position(msg), msg.key());

        UUID eventId = eventId(msg);
        String type = header(msg, "type");
        RegistryCommand command = translator.translate(type, msg.value());

        if (service.process(eventId, type, command)) {
            log.info("PROCESSED  {} type={} event={}", position(msg), type, eventId);
        } else {
            log.info("DUPLICATE  {} type={} event={} (ignored)", position(msg), type, eventId);
        }
        ack.acknowledge();
    }

    static String position(ConsumerRecord<?, ?> msg) {
        return msg.topic() + "-" + msg.partition() + "@" + msg.offset();
    }

    /** Debezium's EventRouter puts the outbox row id in the "id" header. */
    private static UUID eventId(ConsumerRecord<?, ?> msg) {
        String id = header(msg, "id");
        try {
            return UUID.fromString(id);
        } catch (IllegalArgumentException e) {
            throw new InvalidEventException("Header id is not a UUID: " + id, e);
        }
    }

    private static String header(ConsumerRecord<?, ?> msg, String name) {
        Header header = msg.headers().lastHeader(name);
        if (header == null || header.value() == null) {
            throw new InvalidEventException("Missing required header: " + name);
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }
}
