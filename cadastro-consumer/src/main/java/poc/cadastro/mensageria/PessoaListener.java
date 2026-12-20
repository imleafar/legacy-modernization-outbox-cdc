package poc.cadastro.mensageria;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import poc.cadastro.acl.EventoInvalidoException;
import poc.cadastro.acl.TradutorEventoPessoa;
import poc.cadastro.dominio.CadastroService;
import poc.cadastro.dominio.ComandoCadastro;

@Component
public class PessoaListener {

    private static final Logger log = LoggerFactory.getLogger(PessoaListener.class);

    private final TradutorEventoPessoa tradutor;
    private final CadastroService service;

    public PessoaListener(TradutorEventoPessoa tradutor, CadastroService service) {
        this.tradutor = tradutor;
        this.service = service;
    }

    /**
     * Este método NÃO é transacional, e isso é intencional: quando processar() retorna, o commit
     * no banco já aconteceu. Só então o offset é confirmado.
     *
     * <p>Se o processo morrer entre o commit e o ack, o Kafka reentrega a mensagem (entrega pelo
     * menos uma vez) e a tabela eventos_processados a descarta. A ordem inversa perderia eventos.
     */
    @KafkaListener(topics = "${cadastro.topico}")
    public void receber(ConsumerRecord<String, String> msg, Acknowledgment ack) {
        log.info("RECEBIDA   {} chave={}", posicao(msg), msg.key());

        UUID eventId = eventId(msg);
        String tipo = header(msg, "type");
        ComandoCadastro comando = tradutor.traduzir(tipo, msg.value());

        if (service.processar(eventId, tipo, comando)) {
            log.info("PROCESSADA {} tipo={} evento={}", posicao(msg), tipo, eventId);
        } else {
            log.info("DUPLICADA  {} tipo={} evento={} (ignorada)", posicao(msg), tipo, eventId);
        }
        ack.acknowledge();
    }

    static String posicao(ConsumerRecord<?, ?> msg) {
        return msg.topic() + "-" + msg.partition() + "@" + msg.offset();
    }

    /** O EventRouter do Debezium coloca o id da linha da outbox no header "id". */
    private static UUID eventId(ConsumerRecord<?, ?> msg) {
        String id = header(msg, "id");
        try {
            return UUID.fromString(id);
        } catch (IllegalArgumentException e) {
            throw new EventoInvalidoException("Header id não é um UUID: " + id, e);
        }
    }

    private static String header(ConsumerRecord<?, ?> msg, String nome) {
        Header header = msg.headers().lastHeader(nome);
        if (header == null || header.value() == null) {
            throw new EventoInvalidoException("Header obrigatório ausente: " + nome);
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }
}
