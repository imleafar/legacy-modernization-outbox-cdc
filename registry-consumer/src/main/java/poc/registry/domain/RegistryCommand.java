package poc.registry.domain;

import java.util.UUID;

/** What this domain knows how to do. Nothing here is about Kafka, JSON or event versions. */
public sealed interface RegistryCommand {

    UUID sourcePersonId();

    record SaveParticipant(UUID sourcePersonId, String document, String normalizedName, String contact)
            implements RegistryCommand {
    }

    record RemoveParticipant(UUID sourcePersonId) implements RegistryCommand {
    }
}
