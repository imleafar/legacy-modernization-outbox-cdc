package poc.person.domain;

import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
public class Person {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;
    private String document;
    private String name;
    private String email;
    private String phone;
    private Instant createdAt;
    private Instant updatedAt;

    /**
     * Two concurrent updates to the same person: the second one fails instead of overwriting the
     * first. Since the event lives in the same transaction, the loser's event disappears too.
     */
    @Version
    private long version;

    protected Person() {
    }

    public Person(String document, String name, String email, String phone) {
        this.document = document;
        this.name = name;
        this.email = email;
        this.phone = phone;
        this.createdAt = Instant.now();
        this.updatedAt = createdAt;
    }

    public void update(String name, String email, String phone) {
        this.name = name;
        this.email = email;
        this.phone = phone;
        this.updatedAt = Instant.now();
    }

    public UUID getId() { return id; }
    public String getDocument() { return document; }
    public String getName() { return name; }
    public String getEmail() { return email; }
    public String getPhone() { return phone; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
}
