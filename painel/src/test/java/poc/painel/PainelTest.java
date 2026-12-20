package poc.painel;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.Test;

class PainelTest {

    @Test
    void interpretaLogDoProdutor() {
        var linha = InterpretadorDeLog.interpretar(
                "2026 INFO 1 --- [x] p.p.outbox.OutboxPublicador : ROLLBACK   evento=e1 tipo=PessoaAlterada chave=p1").orElseThrow();

        assertThat(linha.tipo()).isEqualTo("rollback");
        assertThat(linha.dados()).containsEntry("eventoId", "e1").containsEntry("chave", "p1");
    }

    @Test
    void interpretaLogDoConsumidor() {
        var linha = InterpretadorDeLog.interpretar(
                "2026 WARN 1 --- [x] p.c.TratamentoDeErros : FALHA      outbox.event.Pessoa-0@15 tentativa=2 motivo=\"role \"x\" negada\"").orElseThrow();

        assertThat(linha.tipo()).isEqualTo("consumidor");
        assertThat(linha.dados()).containsEntry("desfecho", "FALHA").containsEntry("tentativa", 2)
                .containsEntry("posicao", "outbox.event.Pessoa-0@15").containsEntry("motivo", "role \"x\" negada");
        assertThat(InterpretadorDeLog.interpretar("x : RECEBIDA   t-0@1 chave=p1").orElseThrow().dados())
                .containsEntry("chave", "p1");
        assertThat(InterpretadorDeLog.interpretar("x : DUPLICADA  t-0@1 tipo=PessoaAlterada evento=e1 (ignorada)").orElseThrow().dados())
                .containsEntry("tipoEvento", "PessoaAlterada");
        assertThat(InterpretadorDeLog.interpretar("2026 INFO 1 --- [x] Outra : Started")).isEmpty();
    }

    @Test
    void publicacaoNoKafkaSempreVemAntesDaLeituraPeloConsumidor() {
        var barramento = new Barramento();
        barramento.publicar(1000, "consumidor", Map.of("posicao", "t-0@1", "desfecho", "RECEBIDA"));
        barramento.publicar(1005, "kafka", Map.of("posicao", "t-0@1"));
        barramento.publicar(900, "commit", Map.of("eventoId", "e1"));

        assertThat(barramento.retirar(Long.MAX_VALUE)).extracting(Evento::tipo)
                .containsExactly("commit", "kafka", "consumidor");
    }

    @Test
    void leituraLiberadaPeloBufferLevaJuntoAPublicacaoQueChegouDepois() throws Exception {
        var barramento = new Barramento();
        barramento.publicar(1000, "consumidor", Map.of("posicao", "t-0@1", "desfecho", "RECEBIDA"));
        long corte = System.currentTimeMillis();
        Thread.sleep(5);
        barramento.publicar(1008, "kafka", Map.of("posicao", "t-0@1"));

        assertThat(barramento.retirar(corte)).extracting(Evento::tipo).containsExactly("kafka", "consumidor");
        assertThat(barramento.retirar(Long.MAX_VALUE)).isEmpty();
    }
}
