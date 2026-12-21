package poc.person;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.IllegalTransactionStateException;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.MountableFile;
import poc.person.domain.Person;
import poc.person.domain.PersonService;
import poc.person.domain.SimulatedFailureException;
import poc.person.event.PersonEvent;
import poc.person.outbox.OutboxCleanup;
import poc.person.outbox.OutboxPublisher;

/** The tests are deliberately not @Transactional: we need to observe real commits and rollbacks. */
@SpringBootTest
class TransactionalOutboxTest {

    // Same init script as docker-compose: same roles and permissions as the real environment.
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16.16-alpine")
            .withCommand("postgres", "-c", "wal_level=logical")
            .withCopyFileToContainer(MountableFile.forHostPath("../infra/postgres/01-init.sql"),
                    "/docker-entrypoint-initdb.d/01-init.sql");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        postgres.start();
        registry.add("spring.datasource.url", () ->
                "jdbc:postgresql://%s:%d/person_db".formatted(postgres.getHost(), postgres.getMappedPort(5432)));
    }

    @Autowired PersonService service;
    @Autowired OutboxPublisher publisher;
    @Autowired OutboxCleanup cleanup;
    @Autowired JdbcTemplate jdbc;

    @BeforeEach
    void truncateTables() {
        jdbc.execute("truncate person, outbox");
    }

    @Test
    void writesPersonAndEventTogether() {
        Person person = service.register("12345678901", "Ana", "ana@x.com", "11999", false);

        assertThat(count("person")).isEqualTo(1);
        var event = jdbc.queryForMap("""
                select aggregate_type, aggregate_id, type, payload->>'version' as version,
                       payload->'data'->>'document' as document from outbox""");
        assertThat(event)
                .containsEntry("aggregate_type", "Person")
                .containsEntry("aggregate_id", person.getId().toString())
                .containsEntry("type", "PersonRegistered")
                .containsEntry("version", "1")
                .containsEntry("document", "12345678901");
    }

    @Test
    void failureBeforeCommitLeavesNeitherPersonNorEvent() {
        assertThatThrownBy(() -> service.register("12345678901", "Ana", null, null, true))
                .isInstanceOf(SimulatedFailureException.class);

        assertThat(count("person")).isZero();
        assertThat(count("outbox")).isZero();
    }

    @Test
    void failureOnUpdateAndRemovalKeepsPreviousState() {
        UUID id = service.register("12345678901", "Ana", null, null, false).getId();

        assertThatThrownBy(() -> service.update(id, "Another name", null, null, true))
                .isInstanceOf(SimulatedFailureException.class);
        assertThatThrownBy(() -> service.remove(id, true))
                .isInstanceOf(SimulatedFailureException.class);

        assertThat(jdbc.queryForObject("select name from person", String.class)).isEqualTo("Ana");
        assertThat(jdbc.queryForList("select type from outbox", String.class)).containsExactly("PersonRegistered");
    }

    @Test
    void recordingAnEventOutsideATransactionIsForbidden() {
        var event = PersonEvent.registered(new Person("12345678901", "Ana", null, null));

        assertThatThrownBy(() -> publisher.record(event)).isInstanceOf(IllegalTransactionStateException.class);
    }

    @Test
    void cleanupDeletesOnlyOldEvents() {
        service.register("11111111111", "Old", null, null, false);
        jdbc.update("update outbox set created_at = now() - interval '2 hours'");
        service.register("22222222222", "Recent", null, null, false);

        cleanup.cleanUp();

        assertThat(jdbc.queryForList("select payload->'data'->>'fullName' from outbox", String.class))
                .containsExactly("Recent");
    }

    private int count(String table) {
        return jdbc.queryForObject("select count(*) from " + table, Integer.class);
    }
}
