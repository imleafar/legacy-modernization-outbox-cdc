package poc.pessoa.dominio;

import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

@Entity
public class Pessoa {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;
    private String cpf;
    private String nome;
    private String email;
    private String telefone;
    private Instant criadoEm;
    private Instant atualizadoEm;

    /**
     * Duas alterações concorrentes na mesma pessoa: a segunda falha em vez de sobrescrever a
     * primeira. Como o evento está na mesma transação, o evento da perdedora também some.
     */
    @Version
    private long versao;

    protected Pessoa() {
    }

    public Pessoa(String cpf, String nome, String email, String telefone) {
        this.cpf = cpf;
        this.nome = nome;
        this.email = email;
        this.telefone = telefone;
        this.criadoEm = Instant.now();
        this.atualizadoEm = criadoEm;
    }

    public void alterar(String nome, String email, String telefone) {
        this.nome = nome;
        this.email = email;
        this.telefone = telefone;
        this.atualizadoEm = Instant.now();
    }

    public UUID getId() { return id; }
    public String getCpf() { return cpf; }
    public String getNome() { return nome; }
    public String getEmail() { return email; }
    public String getTelefone() { return telefone; }
    public Instant getCriadoEm() { return criadoEm; }
    public Instant getAtualizadoEm() { return atualizadoEm; }
}
