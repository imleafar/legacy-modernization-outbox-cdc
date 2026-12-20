package poc.cadastro.dominio;

import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import java.time.Instant;
import java.util.UUID;

@Entity
public class Participante {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;
    private UUID pessoaOrigemId;
    private String documento;
    private String nomeNormalizado;
    private String contato;
    private Instant atualizadoEm;

    protected Participante() {
    }

    Participante(UUID pessoaOrigemId) {
        this.pessoaOrigemId = pessoaOrigemId;
    }

    void aplicar(ComandoCadastro.SalvarParticipante c) {
        this.documento = c.documento();
        this.nomeNormalizado = c.nomeNormalizado();
        this.contato = c.contato();
        this.atualizadoEm = Instant.now();
    }
}
