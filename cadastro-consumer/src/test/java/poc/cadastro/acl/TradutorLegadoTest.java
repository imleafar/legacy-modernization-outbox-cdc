package poc.cadastro.acl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import poc.cadastro.dominio.ComandoCadastro.RemoverParticipante;
import poc.cadastro.dominio.ComandoCadastro.SalvarParticipante;
import tools.jackson.databind.json.JsonMapper;

class TradutorLegadoTest {

    final TradutorLegado tradutor = new TradutorLegado(JsonMapper.builder().build());

    @Test
    void traduzColunasParaOModeloInterno() {
        var comando = (SalvarParticipante) tradutor.traduzir(mudanca("u", 10, "A")).comando();

        assertThat(comando.nomeNormalizado()).isEqualTo("JOSE");
        assertThat(comando.contato()).isEqualTo("j@x.com | 11 9999");
    }

    @Test
    void exclusaoLogicaEFisicaSaoRemocao() {
        var logica = tradutor.traduzir(mudanca("u", 10, "I")).comando();
        var fisica = tradutor.traduzir("""
                {"op":"d","before":{"cd_pes":1},"after":null,"source":{"lsn":11}}""").comando();

        assertThat(logica).isInstanceOf(RemoverParticipante.class).isEqualTo(fisica);
    }

    @Test
    void idDoEventoEDeterministicoPorPosicaoNoWal() {
        var original = tradutor.traduzir(mudanca("u", 10, "A")).eventId();

        assertThat(tradutor.traduzir(mudanca("u", 10, "A")).eventId()).isEqualTo(original);
        assertThat(tradutor.traduzir(mudanca("u", 11, "A")).eventId()).isNotEqualTo(original);
    }

    @Test
    void colunaRenomeadaNoLegadoEErroDeTraducao() {
        assertThatThrownBy(() -> tradutor.traduzir(mudanca("u", 10, "A").replace("nm_pes", "nm_pessoa")))
                .isInstanceOf(EventoInvalidoException.class).hasMessageContaining("nm_pes");
    }

    private static String mudanca(String op, long lsn, String status) {
        return """
                {"op":"%s","source":{"lsn":%d},"before":null,"after":{"cd_pes":1,"nr_doc":"123","nm_pes":" José ",
                 "ds_eml":"j@x.com","nr_ddd":"11","nr_tel":"9999","st_reg":"%s"}}""".formatted(op, lsn, status);
    }
}
