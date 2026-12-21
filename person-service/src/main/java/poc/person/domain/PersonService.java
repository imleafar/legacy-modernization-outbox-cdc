package poc.person.domain;

import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import poc.person.event.PersonEvent;
import poc.person.outbox.OutboxPublisher;

/**
 * The heart of the pattern. Each method is ONE local transaction that writes the data and the event.
 *
 * <p>There is no call to Kafka here. Writing to the database and publishing to the broker would be
 * two writes to different systems (dual write): a crash between them would lose the event or
 * publish something that never happened.
 */
@Service
public class PersonService {

    private final PersonRepository people;
    private final OutboxPublisher outbox;

    public PersonService(PersonRepository people, OutboxPublisher outbox) {
        this.people = people;
        this.outbox = outbox;
    }

    @Transactional
    public Person register(String document, String name, String email, String phone, boolean simulateFailure) {
        Person person = people.save(new Person(document, name, email, phone));
        outbox.record(PersonEvent.registered(person));
        failIf(simulateFailure);
        return person;
    }

    @Transactional
    public Person update(UUID id, String name, String email, String phone, boolean simulateFailure) {
        Person person = find(id);
        person.update(name, email, phone);
        outbox.record(PersonEvent.updated(person));
        failIf(simulateFailure);
        return person;
    }

    @Transactional
    public void remove(UUID id, boolean simulateFailure) {
        Person person = find(id);
        people.delete(person);
        outbox.record(PersonEvent.removed(person));
        failIf(simulateFailure);
    }

    private Person find(UUID id) {
        return people.findById(id).orElseThrow(() -> new PersonNotFoundException(id));
    }

    /**
     * The flush is essential to the proof: without it Hibernate would not even have sent the
     * statements, and the rollback would undo nothing. With it, the rows are already in PostgreSQL
     * (and in the WAL), but logical decoding only delivers committed transactions, so Debezium never
     * sees them.
     */
    private void failIf(boolean simulateFailure) {
        if (simulateFailure) {
            people.flush();
            throw new SimulatedFailureException();
        }
    }
}
