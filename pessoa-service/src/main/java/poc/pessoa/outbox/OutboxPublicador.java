package poc.pessoa.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import poc.pessoa.evento.EventoPessoa;
import tools.jackson.databind.json.JsonMapper;

@Component
public class OutboxPublicador {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublicador.class);

    private final OutboxRepository repository;
    private final JsonMapper json;

    public OutboxPublicador(OutboxRepository repository, JsonMapper json) {
        this.repository = repository;
        this.json = json;
    }

    /**
     * MANDATORY: exige uma transação já aberta. Chamar isto fora da transação de negócio quebraria
     * a atomicidade em silêncio; assim, o erro aparece na hora.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void registrar(EventoPessoa evento) {
        EventoOutbox linha = repository.save(new EventoOutbox(
                EventoPessoa.AGREGADO,
                evento.pessoaId().toString(),
                evento.tipo(),
                json.writeValueAsString(evento.contrato())));
        registrarDesfechoNoLog(linha);
    }

    /** Só observação (o painel lê este log): diz se a transação que gravou o evento valeu ou não. */
    private static void registrarDesfechoNoLog(EventoOutbox linha) {
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCompletion(int status) {
                log.info("{} evento={} tipo={} chave={}",
                        status == STATUS_COMMITTED ? "COMMIT    " : "ROLLBACK  ",
                        linha.getId(), linha.getType(), linha.getAggregateId());
            }
        });
    }
}
