package poc.cadastro.acl;

import java.util.UUID;
import org.springframework.stereotype.Component;
import poc.cadastro.dominio.ComandoCadastro;
import poc.cadastro.dominio.ComandoCadastro.RemoverParticipante;
import poc.cadastro.dominio.ComandoCadastro.SalvarParticipante;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Anti-Corruption Layer: o único lugar que conhece o contrato do pessoa-service.
 *
 * <p>Entra o JSON do produtor, sai um comando do nosso domínio. Uma versão nova do contrato
 * muda esta classe e mais nada. Campos desconhecidos são ignorados (leitor tolerante), de modo
 * que o produtor pode acrescentar campos sem mudar a versão.
 */
@Component
public class TradutorEventoPessoa {

    private final JsonMapper json;

    public TradutorEventoPessoa(JsonMapper json) {
        this.json = json;
    }

    public ComandoCadastro traduzir(String tipo, String payload) {
        JsonNode evento = ler(payload);
        int versao = evento.path("versao").asInt(0);
        JsonNode dados = evento.path("dados");

        return switch (tipo) {
            case "PessoaCadastrada", "PessoaAlterada" -> switch (versao) {
                case 1 -> salvarV1(dados);
                case 2 -> salvarV2(dados);
                default -> throw versaoNaoSuportada(tipo, versao);
            };
            case "PessoaRemovida" -> switch (versao) {
                case 1, 2 -> new RemoverParticipante(uuid(dados, "pessoaId"));
                default -> throw versaoNaoSuportada(tipo, versao);
            };
            default -> throw new EventoInvalidoException("Tipo de evento desconhecido: " + tipo);
        };
    }

    /** v1: e-mail e telefone em campos soltos. */
    private SalvarParticipante salvarV1(JsonNode dados) {
        return new SalvarParticipante(
                uuid(dados, "pessoaId"),
                obrigatorio(dados, "documento"),
                Normalizador.nome(obrigatorio(dados, "nomeCompleto")),
                Normalizador.contato(opcional(dados, "email"), opcional(dados, "telefone")));
    }

    /** v2 (mudança incompatível): contatos viraram lista de {tipo, valor}. */
    private SalvarParticipante salvarV2(JsonNode dados) {
        String email = null;
        String telefone = null;
        for (JsonNode contato : dados.path("contatos")) {
            switch (obrigatorio(contato, "tipo")) {
                case "EMAIL" -> email = opcional(contato, "valor");
                case "TELEFONE" -> telefone = opcional(contato, "valor");
                default -> { /* tipo de contato que este domínio não usa */ }
            }
        }
        return new SalvarParticipante(
                uuid(dados, "pessoaId"),
                obrigatorio(dados, "documento"),
                Normalizador.nome(obrigatorio(dados, "nomeCompleto")),
                Normalizador.contato(email, telefone));
    }

    private JsonNode ler(String payload) {
        if (payload == null) {
            throw new EventoInvalidoException("Mensagem sem corpo");
        }
        try {
            return json.readTree(payload);
        } catch (JacksonException e) {
            throw new EventoInvalidoException("Corpo não é um JSON válido", e);
        }
    }

    private static EventoInvalidoException versaoNaoSuportada(String tipo, int versao) {
        return new EventoInvalidoException("Versão não suportada de " + tipo + ": " + versao);
    }

    private static String opcional(JsonNode no, String campo) {
        JsonNode valor = no.path(campo);
        return valor.isString() ? valor.stringValue() : null;
    }

    private static String obrigatorio(JsonNode no, String campo) {
        String valor = opcional(no, campo);
        if (valor == null || valor.isBlank()) {
            throw new EventoInvalidoException("Campo obrigatório ausente: " + campo);
        }
        return valor;
    }

    private static UUID uuid(JsonNode no, String campo) {
        try {
            return UUID.fromString(obrigatorio(no, campo));
        } catch (IllegalArgumentException e) {
            throw new EventoInvalidoException("Campo " + campo + " não é um UUID", e);
        }
    }
}
