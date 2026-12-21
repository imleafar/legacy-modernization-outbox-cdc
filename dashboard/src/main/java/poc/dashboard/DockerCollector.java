package poc.dashboard;

import jakarta.annotation.PostConstruct;
import java.io.BufferedReader;
import java.io.IOException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Container state and logs of the two services, through the docker client.
 *
 * <p>Only runs "ps" and "logs" with fixed arguments: nothing coming from the network reaches the
 * command line. Even so, the mounted socket grants full control of Docker. It is a local-POC shortcut.
 */
@Component
public class DockerCollector {

    private static final Logger log = LoggerFactory.getLogger(DockerCollector.class);

    private final EventBus bus;
    private final String project;
    private final Map<String, String> states = new HashMap<>();

    public DockerCollector(EventBus bus, @Value("${dashboard.project}") String project) {
        this.bus = bus;
        this.project = project;
    }

    @Scheduled(fixedDelay = 1000)
    void containerStates() throws IOException {
        for (String line : run("ps", "-a", "--filter", "label=com.docker.compose.project=" + project,
                "--format", "{{.Label \"com.docker.compose.service\"}}|{{.State}}|{{.Status}}")) {
            String[] parts = line.split("\\|", 3);
            if (parts.length < 3) {
                continue;
            }
            String state = !parts[1].equals("running") ? "stopped"
                    : parts[2].contains("health: starting") ? "starting"
                    : parts[2].contains("unhealthy") ? "unhealthy" : "up";
            if (!state.equals(states.put(parts[0], state))) {
                bus.publish("container", Map.of("service", parts[0], "state", state));
            }
        }
    }

    @PostConstruct
    void followLogs() {
        for (String service : List.of("person-service", "registry-consumer")) {
            Thread.ofVirtual().name("logs-" + service).start(() -> follow(service));
        }
    }

    /** "logs -f" ends when the container stops; the loop reconnects and resumes from the last line seen. */
    private void follow(String service) {
        Instant last = Instant.now();
        while (true) {
            try {
                List<String> ids = run("ps", "-aq",
                        "--filter", "label=com.docker.compose.project=" + project,
                        "--filter", "label=com.docker.compose.service=" + service);
                if (!ids.isEmpty()) {
                    Process p = start("logs", "-f", "--timestamps", "--since", last.toString(), ids.getFirst());
                    try (BufferedReader output = p.inputReader()) {
                        for (String line; (line = output.readLine()) != null; ) {
                            Instant ts = timestamp(line);
                            if (ts != null && ts.isAfter(last)) {   // --since includes the line itself
                                last = ts;
                                LogParser.parse(line)
                                        .ifPresent(l -> bus.publish(ts.toEpochMilli(), l.type(), l.data()));
                            }
                        }
                    }
                }
                Thread.sleep(300);
            } catch (InterruptedException e) {
                return;
            } catch (Exception e) {
                log.warn("Failed to read logs from {}: {}", service, e.toString());
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException i) {
                    return;
                }
            }
        }
    }

    private static Instant timestamp(String line) {
        int space = line.indexOf(' ');
        try {
            return space < 0 ? null : Instant.parse(line.substring(0, space));
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    private static List<String> run(String... args) throws IOException {
        try (BufferedReader output = start(args).inputReader()) {
            return output.lines().toList();
        }
    }

    private static Process start(String... args) throws IOException {
        var command = new ArrayList<>(List.of("docker"));
        command.addAll(List.of(args));
        return new ProcessBuilder(command).redirectErrorStream(true).start();
    }
}
