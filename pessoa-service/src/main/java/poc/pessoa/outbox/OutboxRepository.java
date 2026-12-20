package poc.pessoa.outbox;

import java.time.Instant;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

public interface OutboxRepository extends JpaRepository<EventoOutbox, UUID> {

    @Modifying
    @Query("delete from EventoOutbox e where e.createdAt < :limite")
    int apagarAnterioresA(Instant limite);
}
