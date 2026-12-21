package poc.dashboard;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Flow counters. Only publishes what changed since the last collection. */
@Component
public class MetricsCollector {

    private final EventBus bus;
    private final JdbcTemplate person;
    private final JdbcTemplate registry;
    private final JdbcTemplate legacy;
    private final Admin kafka;
    private final String group;
    private final List<String> topics;
    private final Map<String, Object> previous = new HashMap<>();

    public MetricsCollector(EventBus bus,
                            @Value("${dashboard.postgres}") String postgres,
                            @Value("${dashboard.kafka}") String servers,
                            @Value("${dashboard.consumer-group}") String group,
                            @Value("${dashboard.topics}") List<String> topics) {
        this.bus = bus;
        this.person = connect(postgres, "person_db");
        this.registry = connect(postgres, "registry_db");
        this.legacy = connect(postgres, "legacy_db");
        this.kafka = Admin.create(Map.of("bootstrap.servers", servers,
                "default.api.timeout.ms", 4000, "request.timeout.ms", 3000));
        this.group = group;
        this.topics = topics;
    }

    @Scheduled(fixedDelay = 1000)
    void databases() {
        Map<String, Object> m = new LinkedHashMap<>();
        attempt(() -> {
            m.put("outbox", count(person, "outbox"));
            m.put("person", count(person, "person"));
            person.query("""
                    select slot_name, active, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint as retained
                    from pg_replication_slots""", rs -> {
                m.put("slot." + rs.getString("slot_name"), rs.getBoolean("active"));
                m.put("wal." + rs.getString("slot_name"), rs.getLong("retained"));
            });
            m.put("registryAccess", person.queryForObject(
                    "select rolcanlogin from pg_roles where rolname = 'registry_user'", Boolean.class));
        });
        attempt(() -> {
            m.put("participant", count(registry, "participant"));
            m.put("processedEvents", count(registry, "processed_events"));
        });
        attempt(() -> m.put("tbPes", count(legacy, "tb_pes")));
        publishChanges(m);
    }

    @Scheduled(fixedDelay = 1000)
    void kafka() {
        Map<String, Object> m = new LinkedHashMap<>();
        attempt(() -> {
            List<String> all = topics.stream().flatMap(t -> List.of(t, t + ".DLT").stream()).toList();
            Map<TopicPartition, OffsetSpec> query = kafka.describeTopics(all).allTopicNames()
                    .get(4, TimeUnit.SECONDS).values().stream()
                    .flatMap(d -> d.partitions().stream().map(p -> new TopicPartition(d.name(), p.partition())))
                    .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
            var ends = kafka.listOffsets(query).all().get(4, TimeUnit.SECONDS);
            var committed = kafka.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(4, TimeUnit.SECONDS);

            ends.forEach((tp, end) -> {
                m.merge("total." + tp.topic(), end.offset(), (a, b) -> (Long) a + (Long) b);
                if (topics.contains(tp.topic())) {
                    var c = committed.get(tp);
                    m.put("partition." + tp.topic() + "." + tp.partition(), end.offset());
                    m.merge("lag." + tp.topic(), end.offset() - (c == null ? 0 : c.offset()),
                            (a, b) -> (Long) a + (Long) b);
                }
            });
        });
        publishChanges(m);
    }

    private synchronized void publishChanges(Map<String, Object> current) {
        Map<String, Object> changes = new LinkedHashMap<>();
        current.forEach((k, v) -> {
            if (!v.equals(previous.put(k, v))) {
                changes.put(k, v);
            }
        });
        if (!changes.isEmpty()) {
            bus.publish("metrics", changes);
        }
    }

    private static Long count(JdbcTemplate jdbc, String table) {
        return jdbc.queryForObject("select count(*) from " + table, Long.class);
    }

    private interface Collection {
        void run() throws Exception;
    }

    /** A component being down is part of the demo: the old value stays and the container shows as stopped. */
    private static void attempt(Collection collection) {
        try {
            collection.run();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            // try again on the next cycle
        }
    }

    private static JdbcTemplate connect(String postgres, String database) {
        var config = new HikariConfig();
        config.setPoolName("dashboard-" + database);
        config.setJdbcUrl("jdbc:postgresql://" + postgres + "/" + database);
        config.setUsername("dashboard");
        config.setPassword("dashboard");
        config.setMaximumPoolSize(1);
        config.setReadOnly(true);
        config.setConnectionTimeout(2000);
        config.setInitializationFailTimeout(-1);   // start even if the database is down
        return new JdbcTemplate(new HikariDataSource(config));
    }
}
