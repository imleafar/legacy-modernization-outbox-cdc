package poc.registry.acl;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.springframework.stereotype.Component;
import poc.registry.domain.RegistryCommand;
import poc.registry.domain.RegistryCommand.RemoveParticipant;
import poc.registry.domain.RegistryCommand.SaveParticipant;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Anti-Corruption Layer for the legacy system. Compare with {@link PersonEventTranslator}: there a
 * business fact arrives with a contract; here "a row changed" arrives and the meaning must be inferred.
 *
 * <p>What this class is forced to know, and that with the outbox would belong to the producer:
 * physical column names, that st_reg='I' means deletion, and how to assemble a phone number.
 */
@Component
public class LegacyTranslator {

    /** Table CDC has no event id, so the translation must create one too. */
    public record Translation(UUID eventId, String type, RegistryCommand command) {
    }

    private final JsonMapper json;

    public LegacyTranslator(JsonMapper json) {
        this.json = json;
    }

    public Translation translate(String payload) {
        JsonNode envelope;
        try {
            envelope = json.readTree(payload);
        } catch (JacksonException e) {
            throw new InvalidEventException("Body is not valid JSON", e);
        }

        // c = insert, u = update, d = delete, r = read during the initial snapshot
        String op = envelope.path("op").asString("");
        JsonNode row = switch (op) {
            case "c", "u", "r" -> envelope.path("after");
            case "d" -> envelope.path("before");
            default -> throw new InvalidEventException("Unknown CDC operation: '" + op + "'");
        };

        JsonNode code = row.path("cd_pes");
        JsonNode lsn = envelope.path("source").path("lsn");
        if (!code.isIntegralNumber() || !lsn.isIntegralNumber()) {
            throw new InvalidEventException("CDC envelope without cd_pes or source.lsn");
        }

        // The LSN is the change's position in the WAL: if Debezium resends the same change, the id repeats.
        // During the snapshot every row has the same LSN, so the key and the operation are part of the id.
        UUID eventId = uuidOf("event:" + lsn.asLong() + ":" + op + ":" + code.asLong());
        UUID personId = uuidOf("person:" + code.asLong());

        // Soft delete (UPDATE st_reg='I') and hard delete (DELETE) are the same fact for our domain.
        boolean removed = op.equals("d") || "I".equals(text(row, "st_reg"));
        RegistryCommand command = removed ? new RemoveParticipant(personId) : save(personId, row);
        return new Translation(eventId, "legacy.tb_pes:" + op, command);
    }

    private static SaveParticipant save(UUID personId, JsonNode row) {
        String phone = text(row, "nr_tel");
        String areaCode = text(row, "nr_ddd");
        return new SaveParticipant(
                personId,
                required(row, "nr_doc"),
                Normalizer.name(required(row, "nm_pes")),
                Normalizer.contact(text(row, "ds_eml"), phone == null || areaCode == null ? phone : areaCode + " " + phone));
    }

    private static UUID uuidOf(String value) {
        return UUID.nameUUIDFromBytes(("legacy:tb_pes:" + value).getBytes(StandardCharsets.UTF_8));
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node.path(field);
        return value.isString() ? value.stringValue() : null;
    }

    private static String required(JsonNode node, String field) {
        String value = text(node, field);
        if (value == null || value.isBlank()) {
            throw new InvalidEventException("Required column missing or empty: " + field);
        }
        return value;
    }
}
