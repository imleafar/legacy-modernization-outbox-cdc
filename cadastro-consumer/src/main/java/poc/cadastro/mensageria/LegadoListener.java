package poc.cadastro.mensageria;

import static poc.cadastro.mensageria.PessoaListener.posicao;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import poc.cadastro.acl.TradutorLegado;
import poc.cadastro.dominio.CadastroService;

/** Fase 2: mesmas garantias do {@link PessoaListener} (ack após commit, idempotência, DLT). */
@Component
public class LegadoListener {

    private static final Logger log = LoggerFactory.getLogger(LegadoListener.class);

    private final TradutorLegado tradutor;
    private final CadastroService service;

    public LegadoListener(TradutorLegado tradutor, CadastroService service) {
        this.tradutor = tradutor;
        this.service = service;
    }

    @KafkaListener(topics = "${cadastro.topico-legado}")
    public void receber(ConsumerRecord<String, String> msg, Acknowledgment ack) {
        log.info("RECEBIDA   {} chave={}", posicao(msg), msg.key());

        // Depois de cada DELETE o Debezium manda um tombstone (corpo nulo) para a compactação
        // do tópico. É detalhe de infraestrutura, sem significado de negócio.
        if (msg.value() == null) {
            log.info("TOMBSTONE  {} (ignorada)", posicao(msg));
            ack.acknowledge();
            return;
        }

        var traducao = tradutor.traduzir(msg.value());
        if (service.processar(traducao.eventId(), traducao.tipo(), traducao.comando())) {
            log.info("PROCESSADA {} tipo={} evento={}", posicao(msg), traducao.tipo(), traducao.eventId());
        } else {
            log.info("DUPLICADA  {} tipo={} evento={} (ignorada)", posicao(msg), traducao.tipo(), traducao.eventId());
        }
        ack.acknowledge();
    }
}
