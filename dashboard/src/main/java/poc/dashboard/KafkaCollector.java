package poc.dashboard;

import jakarta.annotation.PostConstruct;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Reads the same topics as the POC's consumer without interfering with it: it uses assign() instead
 * of subscribe(), so it joins no group and commits no offset.
 */
@Component
public class KafkaCollector {

    private static final Logger log = LoggerFactory.getLogger(KafkaCollector.class);

    private final EventBus bus;
    private final String servers;
    private final List<String> topics;

    public KafkaCollector(EventBus bus, @Value("${dashboard.kafka}") String servers,
                          @Value("${dashboard.topics}") List<String> topics) {
        this.bus = bus;
        this.servers = servers;
        this.topics = topics;
    }

    @PostConstruct
    void start() {
        Thread.ofPlatform().daemon().name("kafka-collector").start(() -> {
            while (true) {
                try {
                    observe();
                } catch (Exception e) {
                    log.warn("Kafka collection interrupted, retrying: {}", e.toString());
                    try {
                        Thread.sleep(2000);
                    } catch (InterruptedException i) {
                        return;
                    }
                }
            }
        });
    }

    private void observe() {
        Map<String, Object> config = Map.of("bootstrap.servers", servers, "auto.offset.reset", "latest");
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            List<TopicPartition> partitions = topics.stream()
                    .flatMap(t -> consumer.partitionsFor(t).stream())
                    .map(p -> new TopicPartition(p.topic(), p.partition()))
                    .toList();
            consumer.assign(partitions);
            consumer.seekToEnd(partitions);
            while (true) {
                consumer.poll(Duration.ofMillis(500)).forEach(this::publish);
            }
        }
    }

    private void publish(ConsumerRecord<String, String> msg) {
        Map<String, String> headers = new LinkedHashMap<>();
        msg.headers().forEach(h -> headers.put(h.key(),
                h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8)));

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("position", msg.topic() + "-" + msg.partition() + "@" + msg.offset());
        data.put("topic", msg.topic());
        data.put("key", msg.key());
        data.put("eventId", headers.get("id"));
        data.put("eventType", headers.get("type"));
        data.put("headers", headers);
        data.put("payload", msg.value());
        bus.publish("kafka", data);
    }
}
