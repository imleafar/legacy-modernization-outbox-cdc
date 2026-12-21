package poc.registry.domain;

import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ParticipantRepository extends JpaRepository<Participant, UUID> {

    Optional<Participant> findBySourcePersonId(UUID sourcePersonId);

    void deleteBySourcePersonId(UUID sourcePersonId);
}
