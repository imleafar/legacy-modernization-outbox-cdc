package poc.cadastro.mensageria;

import java.sql.SQLException;
import java.sql.SQLTransientException;
import java.time.Duration;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;
import poc.cadastro.acl.EventoInvalidoException;

/**
 * Três destinos para uma falha:
 * <ul>
 *   <li>evento intraduzível: DLT na hora, porque repetir não adianta;</li>
 *   <li>banco indisponível: repete para sempre, porque a mensagem é boa e mandá-la para a DLT
 *       despejaria o tópico inteiro lá durante uma queda;</li>
 *   <li>qualquer outra: algumas tentativas e DLT.</li>
 * </ul>
 * O retry é bloqueante: a partição espera, e por isso a ordem por pessoa é preservada. Tópicos
 * de retry separados (@RetryableTopic) deixariam a próxima mensagem passar na frente.
 */
@Configuration
public class TratamentoDeErros {

    private static final Logger log = LoggerFactory.getLogger(TratamentoDeErros.class);

    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<?, ?> kafka,
                                     @Value("${cadastro.retry.intervalo-inicial}") Duration intervaloInicial,
                                     @Value("${cadastro.retry.tentativas}") int tentativas) {
        // Mesma partição da origem, para manter a ordem relativa também na DLT.
        var dlt = new DeadLetterPublishingRecoverer(kafka,
                (msg, erro) -> new TopicPartition(msg.topic() + ".DLT", msg.partition()));

        var limitado = backoff(intervaloInicial);
        limitado.setMaxAttempts(tentativas);
        var semLimite = backoff(intervaloInicial);

        var handler = new DefaultErrorHandler((msg, erro) -> {
            dlt.accept(msg, erro);
            log.error("DLT        {} motivo=\"{}\"", PessoaListener.posicao(msg), causaRaiz(erro).getMessage());
        }, limitado);

        handler.addNotRetryableExceptions(EventoInvalidoException.class);
        handler.setBackOffFunction((msg, erro) -> bancoIndisponivel(erro) ? semLimite : null);
        handler.setCommitRecovered(true);  // confirma o offset da mensagem enviada à DLT
        handler.setRetryListeners((ConsumerRecord<?, ?> msg, Exception erro, int tentativa) ->
                log.warn("FALHA      {} tentativa={} motivo=\"{}\"",
                        PessoaListener.posicao(msg), tentativa, causaRaiz(erro).getMessage()));
        return handler;
    }

    private static ExponentialBackOff backoff(Duration inicial) {
        var backoff = new ExponentialBackOff(inicial.toMillis(), 2);
        backoff.setMaxInterval(30_000);
        return backoff;
    }

    /** Classes de SQLSTATE: 08 conexão, 53 falta de recursos, 57 servidor parando, 40 deadlock. */
    static boolean bancoIndisponivel(Throwable erro) {
        for (Throwable t = erro; t != null; t = t.getCause()) {
            if (t instanceof SQLTransientException) {
                return true;
            }
            if (t instanceof SQLException sql && sql.getSQLState() != null
                    && sql.getSQLState().matches("(08|53|57|40).*")) {
                return true;
            }
        }
        return false;
    }

    private static Throwable causaRaiz(Throwable erro) {
        Throwable t = erro;
        while (t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }
}
