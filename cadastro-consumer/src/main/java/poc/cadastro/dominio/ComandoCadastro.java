package poc.cadastro.dominio;

import java.util.UUID;

/** O que este domínio sabe fazer. Não há nada aqui sobre Kafka, JSON ou versão de evento. */
public sealed interface ComandoCadastro {

    UUID pessoaOrigemId();

    record SalvarParticipante(UUID pessoaOrigemId, String documento, String nomeNormalizado, String contato)
            implements ComandoCadastro {
    }

    record RemoverParticipante(UUID pessoaOrigemId) implements ComandoCadastro {
    }
}
