package poc.pessoa.outbox;

import java.time.Duration;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Apaga linhas antigas por idade, sem perguntar ao Debezium se já foram publicadas.
 *
 * <p>É seguro: o Debezium lê o WAL, não a tabela, e o replication slot retém o WAL ainda não
 * lido mesmo que a linha já tenha sido apagada. A retenção só existe para depuração e para
 * permitir um novo snapshot se o slot for perdido. Antes do PRIMEIRO registro do conector não há
 * slot: nesse período, linha apagada é evento perdido.
 */
@Component
public class OutboxLimpeza {

    private static final Logger log = LoggerFactory.getLogger(OutboxLimpeza.class);

    private final OutboxRepository repository;
    private final Duration retencao;

    public OutboxLimpeza(OutboxRepository repository, @Value("${outbox.limpeza.retencao}") Duration retencao) {
        this.repository = repository;
        this.retencao = retencao;
    }

    @Scheduled(fixedDelayString = "${outbox.limpeza.intervalo}")
    @Transactional
    public void limpar() {
        int apagadas = repository.apagarAnterioresA(Instant.now().minus(retencao));
        if (apagadas > 0) {
            log.info("Limpeza da outbox: {} linha(s) com mais de {} apagada(s)", apagadas, retencao);
        }
    }
}
