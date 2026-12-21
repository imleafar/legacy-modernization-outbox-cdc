package poc.registry.domain;

import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class RegistryService {

    private final ProcessedEvents processedEvents;
    private final ParticipantRepository participants;

    public RegistryService(ProcessedEvents processedEvents, ParticipantRepository participants) {
        this.processedEvents = processedEvents;
        this.participants = participants;
    }

    /**
     * The idempotency record and the business data live in the SAME transaction. If they were two,
     * a crash in between would leave the event marked without effect (loss) or applied without a
     * mark (duplication).
     *
     * @return false if the event was a duplicate and was ignored
     */
    @Transactional
    public boolean process(UUID eventId, String type, RegistryCommand command) {
        if (!processedEvents.record(eventId, type)) {
            return false;
        }
        switch (command) {
            // Upsert: the event carries the full state, so we do not depend on having seen the previous one.
            case RegistryCommand.SaveParticipant save -> {
                Participant participant = participants.findBySourcePersonId(save.sourcePersonId())
                        .orElseGet(() -> new Participant(save.sourcePersonId()));
                participant.apply(save);
                participants.save(participant);
            }
            case RegistryCommand.RemoveParticipant remove ->
                    participants.deleteBySourcePersonId(remove.sourcePersonId());
        }
        return true;
    }
}
