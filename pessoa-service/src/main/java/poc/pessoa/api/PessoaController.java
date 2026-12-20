package poc.pessoa.api;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import poc.pessoa.dominio.Pessoa;
import poc.pessoa.dominio.PessoaService;

/** {@code ?simularFalha=true} existe só para a POC: força o rollback do cenário 2. */
@RestController
@RequestMapping("/pessoas")
public class PessoaController {

    public record NovaPessoa(
            @NotBlank @Pattern(regexp = "\\d{11}", message = "deve ter 11 dígitos") String cpf,
            @NotBlank String nome, String email, String telefone) {
    }

    public record AlteracaoPessoa(@NotBlank String nome, String email, String telefone) {
    }

    public record PessoaResposta(UUID id, String cpf, String nome, String email, String telefone) {
        static PessoaResposta de(Pessoa p) {
            return new PessoaResposta(p.getId(), p.getCpf(), p.getNome(), p.getEmail(), p.getTelefone());
        }
    }

    private final PessoaService service;

    public PessoaController(PessoaService service) {
        this.service = service;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public PessoaResposta cadastrar(@Valid @RequestBody NovaPessoa p,
                                    @RequestParam(defaultValue = "false") boolean simularFalha) {
        return PessoaResposta.de(service.cadastrar(p.cpf(), p.nome(), p.email(), p.telefone(), simularFalha));
    }

    @PutMapping("/{id}")
    public PessoaResposta alterar(@PathVariable UUID id, @Valid @RequestBody AlteracaoPessoa p,
                                  @RequestParam(defaultValue = "false") boolean simularFalha) {
        return PessoaResposta.de(service.alterar(id, p.nome(), p.email(), p.telefone(), simularFalha));
    }

    @DeleteMapping("/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void remover(@PathVariable UUID id, @RequestParam(defaultValue = "false") boolean simularFalha) {
        service.remover(id, simularFalha);
    }
}
