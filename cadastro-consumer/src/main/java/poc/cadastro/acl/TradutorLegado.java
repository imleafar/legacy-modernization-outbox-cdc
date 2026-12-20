package poc.cadastro.acl;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.springframework.stereotype.Component;
import poc.cadastro.dominio.ComandoCadastro;
import poc.cadastro.dominio.ComandoCadastro.RemoverParticipante;
import poc.cadastro.dominio.ComandoCadastro.SalvarParticipante;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Anti-Corruption Layer do legado. Compare com {@link TradutorEventoPessoa}: lá chega um fato de
 * negócio com contrato; aqui chega "uma linha mudou" e o significado precisa ser deduzido.
 *
 * <p>O que esta classe é obrigada a saber, e que no caso da outbox seria do produtor:
 * nomes físicos de colunas, que st_reg='I' significa exclusão, e como montar um telefone.
 */
@Component
public class TradutorLegado {

    /** Não existe id de evento no CDC de tabela, então a tradução também precisa criar um. */
    public record Traducao(UUID eventId, String tipo, ComandoCadastro comando) {
    }

    private final JsonMapper json;

    public TradutorLegado(JsonMapper json) {
        this.json = json;
    }

    public Traducao traduzir(String payload) {
        JsonNode envelope;
        try {
            envelope = json.readTree(payload);
        } catch (JacksonException e) {
            throw new EventoInvalidoException("Corpo não é um JSON válido", e);
        }

        // c = insert, u = update, d = delete, r = leitura do snapshot inicial
        String op = envelope.path("op").asString("");
        JsonNode linha = switch (op) {
            case "c", "u", "r" -> envelope.path("after");
            case "d" -> envelope.path("before");
            default -> throw new EventoInvalidoException("Operação de CDC desconhecida: '" + op + "'");
        };

        JsonNode codigo = linha.path("cd_pes");
        JsonNode lsn = envelope.path("source").path("lsn");
        if (!codigo.isIntegralNumber() || !lsn.isIntegralNumber()) {
            throw new EventoInvalidoException("Envelope de CDC sem cd_pes ou source.lsn");
        }

        // O LSN é a posição da mudança no WAL: se o Debezium reenviar a mesma mudança, o id se repete.
        // No snapshot todas as linhas têm o mesmo LSN, por isso a chave e a operação entram no id.
        UUID eventId = uuidDe("evento:" + lsn.asLong() + ":" + op + ":" + codigo.asLong());
        UUID pessoaId = uuidDe("pessoa:" + codigo.asLong());

        // Exclusão lógica (UPDATE st_reg='I') e física (DELETE) são o mesmo fato para o nosso domínio.
        boolean removida = op.equals("d") || "I".equals(texto(linha, "st_reg"));
        ComandoCadastro comando = removida ? new RemoverParticipante(pessoaId) : salvar(pessoaId, linha);
        return new Traducao(eventId, "legado.tb_pes:" + op, comando);
    }

    private static SalvarParticipante salvar(UUID pessoaId, JsonNode linha) {
        String telefone = texto(linha, "nr_tel");
        String ddd = texto(linha, "nr_ddd");
        return new SalvarParticipante(
                pessoaId,
                obrigatorio(linha, "nr_doc"),
                Normalizador.nome(obrigatorio(linha, "nm_pes")),
                Normalizador.contato(texto(linha, "ds_eml"), telefone == null || ddd == null ? telefone : ddd + " " + telefone));
    }

    private static UUID uuidDe(String valor) {
        return UUID.nameUUIDFromBytes(("legado:tb_pes:" + valor).getBytes(StandardCharsets.UTF_8));
    }

    private static String texto(JsonNode no, String campo) {
        JsonNode valor = no.path(campo);
        return valor.isString() ? valor.stringValue() : null;
    }

    private static String obrigatorio(JsonNode no, String campo) {
        String valor = texto(no, campo);
        if (valor == null || valor.isBlank()) {
            throw new EventoInvalidoException("Coluna obrigatória ausente ou vazia: " + campo);
        }
        return valor;
    }
}
