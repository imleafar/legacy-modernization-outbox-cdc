package poc.dashboard;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import org.springframework.http.MediaType;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Merges events from the various sources into a single timeline and streams it to browsers.
 *
 * <p>Each source has its own latency, so events wait {@value #DELAY_MS} ms in a buffer and are
 * released ordered by the time they happened.
 */
@Component
public class EventBus {

    static final long DELAY_MS = 600;
    private static final int MAX_HISTORY = 5000;

    public record History(String run, List<Event> events) {
    }

    private record Pending(long arrival, long ts, String type, Map<String, Object> data) {
    }

    /** Changes every time the dashboard starts: the browser knows the numbering restarted. */
    private final String run = UUID.randomUUID().toString();
    private final List<Pending> buffer = new ArrayList<>();
    private final Deque<Event> history = new ArrayDeque<>();
    private final List<SseEmitter> browsers = new CopyOnWriteArrayList<>();
    private long seq;

    public synchronized void publish(long ts, String type, Map<String, Object> data) {
        buffer.add(new Pending(System.currentTimeMillis(), ts, type, data));
    }

    public void publish(String type, Map<String, Object> data) {
        publish(System.currentTimeMillis(), type, data);
    }

    public synchronized History history() {
        return new History(run, List.copyOf(history));
    }

    public SseEmitter connect() {
        var emitter = new SseEmitter(0L);
        emitter.onCompletion(() -> browsers.remove(emitter));
        emitter.onError(e -> browsers.remove(emitter));
        browsers.add(emitter);
        send(emitter, SseEmitter.event().comment("connected"));
        return emitter;
    }

    @Scheduled(fixedDelay = 100)
    void drain() {
        for (Event event : take(System.currentTimeMillis() - DELAY_MS)) {
            for (SseEmitter browser : browsers) {
                send(browser, SseEmitter.event().data(event, MediaType.APPLICATION_JSON));
            }
        }
    }

    @Scheduled(fixedDelay = 15_000)
    void keepAlive() {
        browsers.forEach(b -> send(b, SseEmitter.event().comment("alive")));
    }

    synchronized List<Event> take(long arrivedUntil) {
        List<Pending> ripe = new ArrayList<>(buffer.stream().filter(p -> p.arrival <= arrivedUntil).toList());
        // The publication may have reached the dashboard right after the read: it leaves in the same batch.
        Set<Object> read = ripe.stream().filter(p -> p.type.equals("consumer"))
                .map(p -> p.data.get("position")).collect(Collectors.toSet());
        buffer.stream()
                .filter(p -> p.arrival > arrivedUntil && p.type.equals("kafka") && read.contains(p.data.get("position")))
                .forEach(ripe::add);

        List<Event> out = ripe.stream()
                .map(p -> new Event(0, causal(p), p.type, p.data))
                .sorted(Comparator.comparingLong(Event::ts))
                .map(e -> new Event(++seq, e.ts(), e.type(), e.data()))
                .toList();
        buffer.removeAll(new HashSet<>(ripe));
        history.addAll(out);
        while (history.size() > MAX_HISTORY) {
            history.removeFirst();
        }
        return out;
    }

    /**
     * The POC's consumer may read the message milliseconds before the dashboard does. The Kafka
     * publication came first regardless, so it is put back in the right place.
     */
    private long causal(Pending p) {
        if (!p.type.equals("kafka")) {
            return p.ts;
        }
        long firstRead = buffer.stream()
                .filter(o -> o.type.equals("consumer") && o.data.get("position").equals(p.data.get("position")))
                .mapToLong(Pending::ts).min().orElse(Long.MAX_VALUE);
        return Math.min(p.ts, firstRead - 1);
    }

    private void send(SseEmitter browser, SseEmitter.SseEventBuilder event) {
        try {
            browser.send(event);
        } catch (Exception e) {
            browsers.remove(browser);   // tab closed
        }
    }
}
