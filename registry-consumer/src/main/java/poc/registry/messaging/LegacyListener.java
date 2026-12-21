package poc.registry.messaging;

import static poc.registry.messaging.PersonListener.position;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import poc.registry.acl.LegacyTranslator;
import poc.registry.domain.RegistryService;

/** Phase 2: same guarantees as {@link PersonListener} (ack after commit, idempotency, DLT). */
@Component
public class LegacyListener {

    private static final Logger log = LoggerFactory.getLogger(LegacyListener.class);

    private final LegacyTranslator translator;
    private final RegistryService service;

    public LegacyListener(LegacyTranslator translator, RegistryService service) {
        this.translator = translator;
        this.service = service;
    }

    @KafkaListener(topics = "${registry.legacy-topic}")
    public void receive(ConsumerRecord<String, String> msg, Acknowledgment ack) {
        log.info("RECEIVED   {} key={}", position(msg), msg.key());

        // After each DELETE, Debezium sends a tombstone (null body) for topic compaction.
        // It is an infrastructure detail with no business meaning.
        if (msg.value() == null) {
            log.info("TOMBSTONE  {} (ignored)", position(msg));
            ack.acknowledge();
            return;
        }

        var translation = translator.translate(msg.value());
        if (service.process(translation.eventId(), translation.type(), translation.command())) {
            log.info("PROCESSED  {} type={} event={}", position(msg), translation.type(), translation.eventId());
        } else {
            log.info("DUPLICATE  {} type={} event={} (ignored)", position(msg), translation.type(), translation.eventId());
        }
        ack.acknowledge();
    }
}
