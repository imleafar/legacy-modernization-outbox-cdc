package poc.dashboard;

import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
@RequestMapping("/api")
public class DashboardController {

    /** Sent by scripts/common.sh. level: scenario, title, ok, fail or end. */
    public record Step(String level, String text) {
    }

    private final EventBus bus;

    public DashboardController(EventBus bus) {
        this.bus = bus;
    }

    @PostMapping("/steps")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void step(@RequestBody Step step) {
        bus.publish("step", Map.of("level", step.level(), "text", step.text()));
    }

    @GetMapping("/history")
    EventBus.History history() {
        return bus.history();
    }

    @GetMapping(path = "/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    SseEmitter events() {
        return bus.connect();
    }
}
