package poc.person.event;

import java.time.Instant;
import java.util.UUID;
import poc.person.domain.Person;

/**
 * Domain event ready for the outbox: routing metadata + public contract.
 *
 * <p>The {@link Contract} is what consumers see. It is written by hand, with its own names, and does
 * not serialize the entity: that way the table can change without breaking anyone.
 */
public record PersonEvent(UUID personId, String type, Contract contract) {

    public static final String AGGREGATE = "Person";
    private static final int CURRENT_VERSION = 1;

    public record Contract(int version, Instant occurredAt, Object data) {
    }

    /** Full state: whoever misses an event recovers on the next one. */
    public record PersonData(UUID personId, String document, String fullName, String email, String phone) {
    }

    /** Removal carries only the identity: no point spreading personal data of someone who was removed. */
    public record RemovalData(UUID personId) {
    }

    public static PersonEvent registered(Person p) {
        return create(p, "PersonRegistered", stateOf(p));
    }

    public static PersonEvent updated(Person p) {
        return create(p, "PersonUpdated", stateOf(p));
    }

    public static PersonEvent removed(Person p) {
        return create(p, "PersonRemoved", new RemovalData(p.getId()));
    }

    private static PersonData stateOf(Person p) {
        return new PersonData(p.getId(), p.getDocument(), p.getName(), p.getEmail(), p.getPhone());
    }

    private static PersonEvent create(Person p, String type, Object data) {
        return new PersonEvent(p.getId(), type, new Contract(CURRENT_VERSION, Instant.now(), data));
    }
}
