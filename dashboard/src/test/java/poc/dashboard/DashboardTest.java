package poc.dashboard;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.Test;

class DashboardTest {

    @Test
    void parsesProducerLog() {
        var line = LogParser.parse(
                "2026 INFO 1 --- [x] p.p.outbox.OutboxPublisher : ROLLBACK   event=e1 type=PersonUpdated key=p1").orElseThrow();

        assertThat(line.type()).isEqualTo("rollback");
        assertThat(line.data()).containsEntry("eventId", "e1").containsEntry("key", "p1");
    }

    @Test
    void parsesConsumerLog() {
        var line = LogParser.parse(
                "2026 WARN 1 --- [x] p.r.ErrorHandling : FAILED     outbox.event.Person-0@15 attempt=2 reason=\"role \"x\" denied\"").orElseThrow();

        assertThat(line.type()).isEqualTo("consumer");
        assertThat(line.data()).containsEntry("outcome", "FAILED").containsEntry("attempt", 2)
                .containsEntry("position", "outbox.event.Person-0@15").containsEntry("reason", "role \"x\" denied");
        assertThat(LogParser.parse("x : RECEIVED   t-0@1 key=p1").orElseThrow().data())
                .containsEntry("key", "p1");
        assertThat(LogParser.parse("x : DUPLICATE  t-0@1 type=PersonUpdated event=e1 (ignored)").orElseThrow().data())
                .containsEntry("eventType", "PersonUpdated");
        assertThat(LogParser.parse("2026 INFO 1 --- [x] Other : Started")).isEmpty();
    }

    @Test
    void kafkaPublicationAlwaysComesBeforeTheConsumerRead() {
        var bus = new EventBus();
        bus.publish(1000, "consumer", Map.of("position", "t-0@1", "outcome", "RECEIVED"));
        bus.publish(1005, "kafka", Map.of("position", "t-0@1"));
        bus.publish(900, "commit", Map.of("eventId", "e1"));

        assertThat(bus.take(Long.MAX_VALUE)).extracting(Event::type)
                .containsExactly("commit", "kafka", "consumer");
    }

    @Test
    void readReleasedByTheBufferTakesAlongThePublicationThatArrivedLater() throws Exception {
        var bus = new EventBus();
        bus.publish(1000, "consumer", Map.of("position", "t-0@1", "outcome", "RECEIVED"));
        long cutoff = System.currentTimeMillis();
        Thread.sleep(5);
        bus.publish(1008, "kafka", Map.of("position", "t-0@1"));

        assertThat(bus.take(cutoff)).extracting(Event::type).containsExactly("kafka", "consumer");
        assertThat(bus.take(Long.MAX_VALUE)).isEmpty();
    }
}
