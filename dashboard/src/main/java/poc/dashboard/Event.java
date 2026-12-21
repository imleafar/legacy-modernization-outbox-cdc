package poc.dashboard;

import java.util.Map;

/**
 * Something observed in the architecture.
 *
 * @param type step, commit, rollback, kafka, consumer, container or metrics
 */
public record Event(long seq, long ts, String type, Map<String, Object> data) {
}
