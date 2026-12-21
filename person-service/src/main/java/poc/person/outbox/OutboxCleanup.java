package poc.person.outbox;

import java.time.Duration;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Deletes old rows by age, without asking Debezium whether they were already published.
 *
 * <p>This is safe: Debezium reads the WAL, not the table, and the replication slot retains unread
 * WAL even if the row has already been deleted. Retention exists only for debugging and to allow a
 * new snapshot if the slot is lost. Before the connector is registered for the FIRST time there is
 * no slot: during that window, a deleted row is a lost event.
 */
@Component
public class OutboxCleanup {

    private static final Logger log = LoggerFactory.getLogger(OutboxCleanup.class);

    private final OutboxRepository repository;
    private final Duration retention;

    public OutboxCleanup(OutboxRepository repository, @Value("${outbox.cleanup.retention}") Duration retention) {
        this.repository = repository;
        this.retention = retention;
    }

    @Scheduled(fixedDelayString = "${outbox.cleanup.interval}")
    @Transactional
    public void cleanUp() {
        int deleted = repository.deleteOlderThan(Instant.now().minus(retention));
        if (deleted > 0) {
            log.info("Outbox cleanup: {} row(s) older than {} deleted", deleted, retention);
        }
    }
}
