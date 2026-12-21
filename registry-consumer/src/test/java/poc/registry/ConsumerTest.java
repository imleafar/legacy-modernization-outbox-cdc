package poc.registry;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.MountableFile;

/** Publishes straight to Kafka, in the same format the EventRouter produces. */
@SpringBootTest(properties = "registry.retry.initial-interval=100ms")
class ConsumerTest {

    static final String TOPIC = "outbox.event.Person";
    static final String DLT = TOPIC + ".DLT";

    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16.16-alpine")
            .withCopyFileToContainer(MountableFile.forHostPath("../infra/postgres/01-init.sql"),
                    "/docker-entrypoint-initdb.d/01-init.sql");
    static final KafkaContainer kafkaContainer = new KafkaContainer("apache/kafka:4.3.2");

    static Admin admin;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) throws Exception {
        postgres.start();
        kafkaContainer.start();
        admin = Admin.create(Map.of("bootstrap.servers", kafkaContainer.getBootstrapServers()));
        // One partition: proves the next message goes through the SAME partition as the invalid one.
        admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1), new NewTopic(DLT, 1, (short) 1))).all().get();
        registry.add("spring.kafka.bootstrap-servers", kafkaContainer::getBootstrapServers);
        registry.add("spring.datasource.url", () ->
                "jdbc:postgresql://%s:%d/registry_db".formatted(postgres.getHost(), postgres.getMappedPort(5432)));
    }

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired JdbcTemplate jdbc;

    final UUID person = UUID.randomUUID();

    @BeforeEach
    void truncateTables() {
        jdbc.execute("truncate participant, processed_events");
    }

    @Test
    void repeatedMessageHasNoDuplicateEffect() throws Exception {
        UUID event1 = UUID.randomUUID();
        publish(event1, "PersonRegistered", v1("Old name"));
        publish(UUID.randomUUID(), "PersonUpdated", v1("New name"));
        // Without idempotency, this redelivery would bring back the old name.
        publish(event1, "PersonRegistered", v1("Old name"));
        awaitAllConsumed();

        assertThat(names()).containsExactly("NEW NAME");
        assertThat(count("processed_events")).isEqualTo(2);
    }

    @Test
    void translatesToTheInternalModelInBothVersions() throws Exception {
        publish(UUID.randomUUID(), "PersonRegistered", v1("  João  da Conceição "));
        awaitAllConsumed();
        assertThat(jdbc.queryForMap("select normalized_name, contact from participant"))
                .containsEntry("normalized_name", "JOAO DA CONCEICAO")
                .containsEntry("contact", "a@x.com | 1199");

        publish(UUID.randomUUID(), "PersonUpdated", """
                {"version":2,"data":{"personId":"%s","document":"123","fullName":"João",
                 "contacts":[{"type":"PHONE","value":"2188"},{"type":"EMAIL","value":"b@x.com"}]}}""".formatted(person));
        awaitAllConsumed();
        assertThat(jdbc.queryForObject("select contact from participant", String.class)).isEqualTo("b@x.com | 2188");
    }

    @Test
    void invalidMessagesGoToDltWithoutBlockingThePartition() throws Exception {
        long dltBefore = end(DLT);
        publish(UUID.randomUUID(), "PersonRegistered", "{broken");
        publish(UUID.randomUUID(), "PersonRegistered", "{\"version\":99,\"data\":{}}");
        publish(UUID.randomUUID(), "PersonRegistered", v1("After the error"));
        awaitAllConsumed();

        assertThat(end(DLT) - dltBefore).isEqualTo(2);
        assertThat(names()).containsExactly("AFTER THE ERROR");
    }

    @Test
    void writeFailureAlsoRollsBackTheIdempotencyRecord() throws Exception {
        long dltBefore = end(DLT);
        // Name longer than the column: translates fine, but the database rejects it inside the transaction.
        publish(UUID.randomUUID(), "PersonRegistered", v1("x".repeat(201)));
        awaitAllConsumed();

        assertThat(end(DLT) - dltBefore).isEqualTo(1);
        // Had the mark stayed, reprocessing the DLT would ignore the event as a "duplicate".
        assertThat(count("processed_events")).isZero();
    }

    @Test
    void successiveUpdatesToTheSamePersonEndInTheLatestState() throws Exception {
        for (int i = 1; i <= 20; i++) {
            publish(UUID.randomUUID(), "PersonUpdated", v1("Name " + i));
        }
        awaitAllConsumed();
        assertThat(names()).containsExactly("NAME 20");

        publish(UUID.randomUUID(), "PersonRemoved", "{\"version\":1,\"data\":{\"personId\":\"%s\"}}".formatted(person));
        awaitAllConsumed();
        assertThat(count("participant")).isZero();
    }

    private String v1(String name) {
        return """
                {"version":1,"data":{"personId":"%s","document":"123","fullName":"%s","email":"a@x.com","phone":"1199"}}"""
                .formatted(person, name);
    }

    private void publish(UUID eventId, String type, String payload) throws Exception {
        var msg = new ProducerRecord<>(TOPIC, person.toString(), payload);
        msg.headers().add("id", eventId.toString().getBytes(UTF_8)).add("type", type.getBytes(UTF_8));
        kafka.send(msg).get();
    }

    /** The committed offset reached the end of the topic: as a bonus, it validates the manual commit. */
    private void awaitAllConsumed() throws Exception {
        long end = end(TOPIC);
        await().atMost(Duration.ofSeconds(30)).until(() -> {
            OffsetAndMetadata offset = admin.listConsumerGroupOffsets("registry-consumer")
                    .partitionsToOffsetAndMetadata().get().get(new TopicPartition(TOPIC, 0));
            return offset != null && offset.offset() == end;
        });
    }

    private long end(String topic) throws Exception {
        var partition = new TopicPartition(topic, 0);
        return admin.listOffsets(Map.of(partition, OffsetSpec.latest())).partitionResult(partition).get().offset();
    }

    private List<String> names() {
        return jdbc.queryForList("select normalized_name from participant", String.class);
    }

    private int count(String table) {
        return jdbc.queryForObject("select count(*) from " + table, Integer.class);
    }
}
