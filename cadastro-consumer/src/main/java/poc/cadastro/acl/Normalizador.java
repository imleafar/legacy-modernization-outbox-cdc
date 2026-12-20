package poc.cadastro.acl;

import java.text.Normalizer;
import java.util.Locale;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Regras de conversão para o vocabulário do cadastro. */
final class Normalizador {

    private Normalizador() {
    }

    /** "  João  da Silva " vira "JOAO DA SILVA". */
    static String nome(String nome) {
        return Normalizer.normalize(nome, Normalizer.Form.NFD)
                .replaceAll("\\p{M}", "")
                .strip()
                .replaceAll("\\s+", " ")
                .toUpperCase(Locale.ROOT);
    }

    static String contato(String email, String telefone) {
        String contato = Stream.of(email, telefone)
                .filter(v -> v != null && !v.isBlank())
                .map(String::strip)
                .collect(Collectors.joining(" | "));
        return contato.isEmpty() ? "SEM CONTATO" : contato;
    }
}
