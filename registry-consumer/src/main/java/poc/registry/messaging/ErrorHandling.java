package poc.registry.messaging;

import java.sql.SQLException;
import java.sql.SQLTransientException;
import java.time.Duration;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;
import poc.registry.acl.InvalidEventException;

/**
 * Three destinations for a failure:
 * <ul>
 *   <li>untranslatable event: DLT right away, because retrying will not help;</li>
 *   <li>database unavailable: retry forever, because the message is fine and sending it to the DLT
 *       would dump the whole topic there during an outage;</li>
 *   <li>anything else: a few attempts, then DLT.</li>
 * </ul>
 * Retries are blocking: the partition waits, which is why ordering per person is preserved. Separate
 * retry topics (@RetryableTopic) would let the next message jump ahead.
 */
@Configuration
public class ErrorHandling {

    private static final Logger log = LoggerFactory.getLogger(ErrorHandling.class);

    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<?, ?> kafka,
                                     @Value("${registry.retry.initial-interval}") Duration initialInterval,
                                     @Value("${registry.retry.attempts}") int attempts) {
        // Same partition as the source, to keep relative ordering in the DLT too.
        var dlt = new DeadLetterPublishingRecoverer(kafka,
                (msg, error) -> new TopicPartition(msg.topic() + ".DLT", msg.partition()));

        var bounded = backoff(initialInterval);
        bounded.setMaxAttempts(attempts);
        var unbounded = backoff(initialInterval);

        var handler = new DefaultErrorHandler((msg, error) -> {
            dlt.accept(msg, error);
            log.error("DLT        {} reason=\"{}\"", PersonListener.position(msg), rootCause(error).getMessage());
        }, bounded);

        handler.addNotRetryableExceptions(InvalidEventException.class);
        handler.setBackOffFunction((msg, error) -> databaseUnavailable(error) ? unbounded : null);
        handler.setCommitRecovered(true);  // commits the offset of the message sent to the DLT
        handler.setRetryListeners((ConsumerRecord<?, ?> msg, Exception error, int attempt) ->
                log.warn("FAILED     {} attempt={} reason=\"{}\"",
                        PersonListener.position(msg), attempt, rootCause(error).getMessage()));
        return handler;
    }

    private static ExponentialBackOff backoff(Duration initial) {
        var backoff = new ExponentialBackOff(initial.toMillis(), 2);
        backoff.setMaxInterval(30_000);
        return backoff;
    }

    /** SQLSTATE classes: 08 connection, 53 insufficient resources, 57 server shutting down, 40 deadlock. */
    static boolean databaseUnavailable(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause()) {
            if (t instanceof SQLTransientException) {
                return true;
            }
            if (t instanceof SQLException sql && sql.getSQLState() != null
                    && sql.getSQLState().matches("(08|53|57|40).*")) {
                return true;
            }
        }
        return false;
    }

    private static Throwable rootCause(Throwable error) {
        Throwable t = error;
        while (t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }
}
