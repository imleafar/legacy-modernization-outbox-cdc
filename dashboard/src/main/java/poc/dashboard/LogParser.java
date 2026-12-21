package poc.dashboard;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Turns the services' log lines into events. Uninteresting lines return empty. */
final class LogParser {

    private static final Pattern PRODUCER =
            Pattern.compile(" : (COMMIT|ROLLBACK)\\s+event=(\\S+) type=(\\S+) key=(\\S+)");
    private static final Pattern CONSUMER =
            Pattern.compile(" : (RECEIVED|PROCESSED|DUPLICATE|TOMBSTONE|FAILED|DLT)\\s+(\\S+-\\d+@\\d+)(.*)");
    private static final Pattern ATTEMPT = Pattern.compile("attempt=(\\d+)");
    private static final Pattern TYPE = Pattern.compile(" type=(\\S+) event=");
    private static final Pattern KEY = Pattern.compile("^ key=(\\S+)");
    private static final Pattern REASON = Pattern.compile("reason=\"(.*?)\"?$");

    record Line(String type, Map<String, Object> data) {
    }

    private LogParser() {
    }

    static Optional<Line> parse(String line) {
        Matcher m = PRODUCER.matcher(line);
        if (m.find()) {
            return Optional.of(new Line(m.group(1).toLowerCase(), Map.of(
                    "eventId", m.group(2), "eventType", m.group(3), "key", m.group(4))));
        }
        m = CONSUMER.matcher(line);
        if (m.find()) {
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("outcome", m.group(1));
            data.put("position", m.group(2));
            Matcher attempt = ATTEMPT.matcher(m.group(3));
            if (attempt.find()) {
                data.put("attempt", Integer.valueOf(attempt.group(1)));
            }
            // Only needed for messages published before the dashboard started.
            Matcher type = TYPE.matcher(m.group(3));
            if (type.find()) {
                data.put("eventType", type.group(1));
            }
            Matcher key = KEY.matcher(m.group(3));
            if (key.find()) {
                data.put("key", key.group(1));
            }
            Matcher reason = REASON.matcher(m.group(3));
            if (reason.find()) {
                data.put("reason", reason.group(1));
            }
            return Optional.of(new Line("consumer", data));
        }
        return Optional.empty();
    }
}
