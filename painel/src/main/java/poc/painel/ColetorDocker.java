package poc.painel;

import jakarta.annotation.PostConstruct;
import java.io.BufferedReader;
import java.io.IOException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Estado dos containers e logs dos dois serviços, pelo cliente docker.
 *
 * <p>Só executa "ps" e "logs", com argumentos fixos: nada que venha da rede chega à linha de
 * comando. Mesmo assim, o socket montado dá controle total do Docker. É um atalho de POC local.
 */
@Component
public class ColetorDocker {

    private static final Logger log = LoggerFactory.getLogger(ColetorDocker.class);

    private final Barramento barramento;
    private final String projeto;
    private final Map<String, String> estados = new HashMap<>();

    public ColetorDocker(Barramento barramento, @Value("${painel.projeto}") String projeto) {
        this.barramento = barramento;
        this.projeto = projeto;
    }

    @Scheduled(fixedDelay = 1000)
    void estadoDosContainers() throws IOException {
        for (String linha : executar("ps", "-a", "--filter", "label=com.docker.compose.project=" + projeto,
                "--format", "{{.Label \"com.docker.compose.service\"}}|{{.State}}|{{.Status}}")) {
            String[] partes = linha.split("\\|", 3);
            if (partes.length < 3) {
                continue;
            }
            String estado = !partes[1].equals("running") ? "parado"
                    : partes[2].contains("health: starting") ? "subindo"
                    : partes[2].contains("unhealthy") ? "com problema" : "no ar";
            if (!estado.equals(estados.put(partes[0], estado))) {
                barramento.publicar("container", Map.of("servico", partes[0], "estado", estado));
            }
        }
    }

    @PostConstruct
    void seguirLogs() {
        for (String servico : List.of("pessoa-service", "cadastro-consumer")) {
            Thread.ofVirtual().name("logs-" + servico).start(() -> seguir(servico));
        }
    }

    /** O "logs -f" termina quando o container para; o laço reconecta e retoma da última linha vista. */
    private void seguir(String servico) {
        Instant ultima = Instant.now();
        while (true) {
            try {
                List<String> ids = executar("ps", "-aq",
                        "--filter", "label=com.docker.compose.project=" + projeto,
                        "--filter", "label=com.docker.compose.service=" + servico);
                if (!ids.isEmpty()) {
                    Process p = iniciar("logs", "-f", "--timestamps", "--since", ultima.toString(), ids.getFirst());
                    try (BufferedReader saida = p.inputReader()) {
                        for (String linha; (linha = saida.readLine()) != null; ) {
                            Instant ts = horario(linha);
                            if (ts != null && ts.isAfter(ultima)) {   // --since inclui a própria linha
                                ultima = ts;
                                InterpretadorDeLog.interpretar(linha)
                                        .ifPresent(l -> barramento.publicar(ts.toEpochMilli(), l.tipo(), l.dados()));
                            }
                        }
                    }
                }
                Thread.sleep(300);
            } catch (InterruptedException e) {
                return;
            } catch (Exception e) {
                log.warn("Falha ao ler logs de {}: {}", servico, e.toString());
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException i) {
                    return;
                }
            }
        }
    }

    private static Instant horario(String linha) {
        int espaco = linha.indexOf(' ');
        try {
            return espaco < 0 ? null : Instant.parse(linha.substring(0, espaco));
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    private static List<String> executar(String... args) throws IOException {
        try (BufferedReader saida = iniciar(args).inputReader()) {
            return saida.lines().toList();
        }
    }

    private static Process iniciar(String... args) throws IOException {
        var comando = new java.util.ArrayList<>(List.of("docker"));
        comando.addAll(List.of(args));
        return new ProcessBuilder(comando).redirectErrorStream(true).start();
    }
}
