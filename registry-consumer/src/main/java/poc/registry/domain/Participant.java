package poc.registry.domain;

import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import java.time.Instant;
import java.util.UUID;

@Entity
public class Participant {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;
    private UUID sourcePersonId;
    private String document;
    private String normalizedName;
    private String contact;
    private Instant updatedAt;

    protected Participant() {
    }

    Participant(UUID sourcePersonId) {
        this.sourcePersonId = sourcePersonId;
    }

    void apply(RegistryCommand.SaveParticipant c) {
        this.document = c.document();
        this.normalizedName = c.normalizedName();
        this.contact = c.contact();
        this.updatedAt = Instant.now();
    }
}
