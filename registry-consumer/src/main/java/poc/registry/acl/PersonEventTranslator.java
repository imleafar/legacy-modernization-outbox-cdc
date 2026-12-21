package poc.registry.acl;

import java.util.UUID;
import org.springframework.stereotype.Component;
import poc.registry.domain.RegistryCommand;
import poc.registry.domain.RegistryCommand.RemoveParticipant;
import poc.registry.domain.RegistryCommand.SaveParticipant;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Anti-Corruption Layer: the only place that knows person-service's contract.
 *
 * <p>The producer's JSON comes in, a command of our own domain comes out. A new contract version
 * changes this class and nothing else. Unknown fields are ignored (tolerant reader), so the
 * producer can add fields without bumping the version.
 */
@Component
public class PersonEventTranslator {

    private final JsonMapper json;

    public PersonEventTranslator(JsonMapper json) {
        this.json = json;
    }

    public RegistryCommand translate(String type, String payload) {
        JsonNode event = read(payload);
        int version = event.path("version").asInt(0);
        JsonNode data = event.path("data");

        return switch (type) {
            case "PersonRegistered", "PersonUpdated" -> switch (version) {
                case 1 -> saveV1(data);
                case 2 -> saveV2(data);
                default -> throw unsupportedVersion(type, version);
            };
            case "PersonRemoved" -> switch (version) {
                case 1, 2 -> new RemoveParticipant(uuid(data, "personId"));
                default -> throw unsupportedVersion(type, version);
            };
            default -> throw new InvalidEventException("Unknown event type: " + type);
        };
    }

    /** v1: e-mail and phone as separate fields. */
    private SaveParticipant saveV1(JsonNode data) {
        return new SaveParticipant(
                uuid(data, "personId"),
                required(data, "document"),
                Normalizer.name(required(data, "fullName")),
                Normalizer.contact(optional(data, "email"), optional(data, "phone")));
    }

    /** v2 (breaking change): contacts became a list of {type, value}. */
    private SaveParticipant saveV2(JsonNode data) {
        String email = null;
        String phone = null;
        for (JsonNode contact : data.path("contacts")) {
            switch (required(contact, "type")) {
                case "EMAIL" -> email = optional(contact, "value");
                case "PHONE" -> phone = optional(contact, "value");
                default -> { /* contact type this domain does not use */ }
            }
        }
        return new SaveParticipant(
                uuid(data, "personId"),
                required(data, "document"),
                Normalizer.name(required(data, "fullName")),
                Normalizer.contact(email, phone));
    }

    private JsonNode read(String payload) {
        if (payload == null) {
            throw new InvalidEventException("Message has no body");
        }
        try {
            return json.readTree(payload);
        } catch (JacksonException e) {
            throw new InvalidEventException("Body is not valid JSON", e);
        }
    }

    private static InvalidEventException unsupportedVersion(String type, int version) {
        return new InvalidEventException("Unsupported version of " + type + ": " + version);
    }

    private static String optional(JsonNode node, String field) {
        JsonNode value = node.path(field);
        return value.isString() ? value.stringValue() : null;
    }

    private static String required(JsonNode node, String field) {
        String value = optional(node, field);
        if (value == null || value.isBlank()) {
            throw new InvalidEventException("Missing required field: " + field);
        }
        return value;
    }

    private static UUID uuid(JsonNode node, String field) {
        try {
            return UUID.fromString(required(node, field));
        } catch (IllegalArgumentException e) {
            throw new InvalidEventException("Field " + field + " is not a UUID", e);
        }
    }
}
