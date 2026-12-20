package poc.cadastro.dominio;

import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ParticipanteRepository extends JpaRepository<Participante, UUID> {

    Optional<Participante> findByPessoaOrigemId(UUID pessoaOrigemId);

    void deleteByPessoaOrigemId(UUID pessoaOrigemId);
}
