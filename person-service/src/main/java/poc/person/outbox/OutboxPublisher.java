package poc.person.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import poc.person.event.PersonEvent;
import tools.jackson.databind.json.JsonMapper;

@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxRepository repository;
    private final JsonMapper json;

    public OutboxPublisher(OutboxRepository repository, JsonMapper json) {
        this.repository = repository;
        this.json = json;
    }

    /**
     * MANDATORY: requires a transaction that is already open. Calling this outside the business
     * transaction would silently break atomicity; this way the error shows up immediately.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void record(PersonEvent event) {
        OutboxEvent row = repository.save(new OutboxEvent(
                PersonEvent.AGGREGATE,
                event.personId().toString(),
                event.type(),
                json.writeValueAsString(event.contract())));
        logOutcome(row);
    }

    /** Observability only (the dashboard reads this log): tells whether the transaction that wrote the event held. */
    private static void logOutcome(OutboxEvent row) {
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCompletion(int status) {
                log.info("{} event={} type={} key={}",
                        status == STATUS_COMMITTED ? "COMMIT    " : "ROLLBACK  ",
                        row.getId(), row.getType(), row.getAggregateId());
            }
        });
    }
}
