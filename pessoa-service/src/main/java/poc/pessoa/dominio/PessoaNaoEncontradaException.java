package poc.pessoa.dominio;

import java.util.UUID;

public class PessoaNaoEncontradaException extends RuntimeException {

    public PessoaNaoEncontradaException(UUID id) {
        super("Pessoa não encontrada: " + id);
    }
}
