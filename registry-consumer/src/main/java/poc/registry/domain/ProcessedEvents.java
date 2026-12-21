package poc.registry.domain;

import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class ProcessedEvents {

    private final JdbcTemplate jdbc;

    public ProcessedEvents(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Returns false if the event was already processed.
     *
     * <p>A single INSERT, not "SELECT then INSERT": if two instances receive the same event, the
     * second one waits on the PK until the first finishes and then sees the conflict.
     */
    public boolean record(UUID eventId, String type) {
        return jdbc.update("insert into processed_events (event_id, type) values (?, ?) on conflict do nothing",
                eventId, type) == 1;
    }
}
