package poc.registry.acl;

import java.text.Normalizer.Form;
import java.util.Locale;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Conversion rules into the registry's vocabulary. */
final class Normalizer {

    private Normalizer() {
    }

    /** "  João  da Silva " becomes "JOAO DA SILVA". */
    static String name(String name) {
        return java.text.Normalizer.normalize(name, Form.NFD)
                .replaceAll("\\p{M}", "")
                .strip()
                .replaceAll("\\s+", " ")
                .toUpperCase(Locale.ROOT);
    }

    static String contact(String email, String phone) {
        String contact = Stream.of(email, phone)
                .filter(v -> v != null && !v.isBlank())
                .map(String::strip)
                .collect(Collectors.joining(" | "));
        return contact.isEmpty() ? "NO CONTACT" : contact;
    }
}
