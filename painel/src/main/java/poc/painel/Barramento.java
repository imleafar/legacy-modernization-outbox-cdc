package poc.painel;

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
 * Junta os eventos das várias fontes em uma linha do tempo única e a envia aos navegadores.
 *
 * <p>Cada fonte tem sua latência, então os eventos ficam {@value #ESPERA_MS} ms em um buffer e
 * saem ordenados pelo horário em que aconteceram.
 */
@Component
public class Barramento {

    static final long ESPERA_MS = 600;
    private static final int MAX_HISTORICO = 5000;

    public record Historico(String execucao, List<Evento> eventos) {
    }

    private record Pendente(long chegada, long ts, String tipo, Map<String, Object> dados) {
    }

    /** Muda a cada subida do painel: o navegador sabe que a numeração recomeçou. */
    private final String execucao = UUID.randomUUID().toString();
    private final List<Pendente> buffer = new ArrayList<>();
    private final Deque<Evento> historico = new ArrayDeque<>();
    private final List<SseEmitter> navegadores = new CopyOnWriteArrayList<>();
    private long seq;

    public synchronized void publicar(long ts, String tipo, Map<String, Object> dados) {
        buffer.add(new Pendente(System.currentTimeMillis(), ts, tipo, dados));
    }

    public void publicar(String tipo, Map<String, Object> dados) {
        publicar(System.currentTimeMillis(), tipo, dados);
    }

    public synchronized Historico historico() {
        return new Historico(execucao, List.copyOf(historico));
    }

    public SseEmitter conectar() {
        var emitter = new SseEmitter(0L);
        emitter.onCompletion(() -> navegadores.remove(emitter));
        emitter.onError(e -> navegadores.remove(emitter));
        navegadores.add(emitter);
        enviar(emitter, SseEmitter.event().comment("conectado"));
        return emitter;
    }

    @Scheduled(fixedDelay = 100)
    void drenar() {
        for (Evento evento : retirar(System.currentTimeMillis() - ESPERA_MS)) {
            for (SseEmitter navegador : navegadores) {
                enviar(navegador, SseEmitter.event().data(evento, MediaType.APPLICATION_JSON));
            }
        }
    }

    @Scheduled(fixedDelay = 15_000)
    void manterConexoes() {
        navegadores.forEach(n -> enviar(n, SseEmitter.event().comment("vivo")));
    }

    synchronized List<Evento> retirar(long chegadosAte) {
        List<Pendente> maduros = new ArrayList<>(buffer.stream().filter(p -> p.chegada <= chegadosAte).toList());
        // A publicação pode ter chegado ao painel logo depois da leitura: sai no mesmo lote que ela.
        Set<Object> lidas = maduros.stream().filter(p -> p.tipo.equals("consumidor"))
                .map(p -> p.dados.get("posicao")).collect(Collectors.toSet());
        buffer.stream()
                .filter(p -> p.chegada > chegadosAte && p.tipo.equals("kafka") && lidas.contains(p.dados.get("posicao")))
                .forEach(maduros::add);

        List<Evento> saida = maduros.stream()
                .map(p -> new Evento(0, causal(p), p.tipo, p.dados))
                .sorted(Comparator.comparingLong(Evento::ts))
                .map(e -> new Evento(++seq, e.ts(), e.tipo(), e.dados()))
                .toList();
        buffer.removeAll(new HashSet<>(maduros));
        historico.addAll(saida);
        while (historico.size() > MAX_HISTORICO) {
            historico.removeFirst();
        }
        return saida;
    }

    /**
     * O consumidor da POC pode ler a mensagem milissegundos antes do painel. A publicação no
     * Kafka veio antes, de qualquer forma, então ela é recolocada no lugar certo.
     */
    private long causal(Pendente p) {
        if (!p.tipo.equals("kafka")) {
            return p.ts;
        }
        long primeiraLeitura = buffer.stream()
                .filter(o -> o.tipo.equals("consumidor") && o.dados.get("posicao").equals(p.dados.get("posicao")))
                .mapToLong(Pendente::ts).min().orElse(Long.MAX_VALUE);
        return Math.min(p.ts, primeiraLeitura - 1);
    }

    private void enviar(SseEmitter navegador, SseEmitter.SseEventBuilder evento) {
        try {
            navegador.send(evento);
        } catch (Exception e) {
            navegadores.remove(navegador);   // aba fechada
        }
    }
}
