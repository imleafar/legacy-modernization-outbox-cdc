package poc.pessoa;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.IllegalTransactionStateException;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.MountableFile;
import poc.pessoa.dominio.FalhaSimuladaException;
import poc.pessoa.dominio.Pessoa;
import poc.pessoa.dominio.PessoaService;
import poc.pessoa.evento.EventoPessoa;
import poc.pessoa.outbox.OutboxLimpeza;
import poc.pessoa.outbox.OutboxPublicador;

/** Os testes não são @Transactional de propósito: precisamos observar commit e rollback reais. */
@SpringBootTest
class OutboxTransacionalTest {

    // Mesmo script de init do docker-compose: mesmas roles e permissões do ambiente real.
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16.16-alpine")
            .withCommand("postgres", "-c", "wal_level=logical")
            .withCopyFileToContainer(MountableFile.forHostPath("../infra/postgres/01-init.sql"),
                    "/docker-entrypoint-initdb.d/01-init.sql");

    @DynamicPropertySource
    static void propriedades(DynamicPropertyRegistry registry) {
        postgres.start();
        registry.add("spring.datasource.url", () ->
                "jdbc:postgresql://%s:%d/pessoa_db".formatted(postgres.getHost(), postgres.getMappedPort(5432)));
    }

    @Autowired PessoaService service;
    @Autowired OutboxPublicador publicador;
    @Autowired OutboxLimpeza limpeza;
    @Autowired JdbcTemplate jdbc;

    @BeforeEach
    void limparTabelas() {
        jdbc.execute("truncate pessoa, outbox");
    }

    @Test
    void gravaPessoaEEventoJuntos() {
        Pessoa pessoa = service.cadastrar("12345678901", "Ana", "ana@x.com", "11999", false);

        assertThat(contar("pessoa")).isEqualTo(1);
        var evento = jdbc.queryForMap("""
                select aggregate_type, aggregate_id, type, payload->>'versao' as versao,
                       payload->'dados'->>'documento' as documento from outbox""");
        assertThat(evento)
                .containsEntry("aggregate_type", "Pessoa")
                .containsEntry("aggregate_id", pessoa.getId().toString())
                .containsEntry("type", "PessoaCadastrada")
                .containsEntry("versao", "1")
                .containsEntry("documento", "12345678901");
    }

    @Test
    void falhaAntesDoCommitNaoDeixaNemPessoaNemEvento() {
        assertThatThrownBy(() -> service.cadastrar("12345678901", "Ana", null, null, true))
                .isInstanceOf(FalhaSimuladaException.class);

        assertThat(contar("pessoa")).isZero();
        assertThat(contar("outbox")).isZero();
    }

    @Test
    void falhaNaAlteracaoENaRemocaoPreservaEstadoAnterior() {
        UUID id = service.cadastrar("12345678901", "Ana", null, null, false).getId();

        assertThatThrownBy(() -> service.alterar(id, "Outro nome", null, null, true))
                .isInstanceOf(FalhaSimuladaException.class);
        assertThatThrownBy(() -> service.remover(id, true))
                .isInstanceOf(FalhaSimuladaException.class);

        assertThat(jdbc.queryForObject("select nome from pessoa", String.class)).isEqualTo("Ana");
        assertThat(jdbc.queryForList("select type from outbox", String.class)).containsExactly("PessoaCadastrada");
    }

    @Test
    void registrarEventoForaDeTransacaoEProibido() {
        var evento = EventoPessoa.cadastrada(new Pessoa("12345678901", "Ana", null, null));

        assertThatThrownBy(() -> publicador.registrar(evento)).isInstanceOf(IllegalTransactionStateException.class);
    }

    @Test
    void limpezaApagaSomenteEventosAntigos() {
        service.cadastrar("11111111111", "Antiga", null, null, false);
        jdbc.update("update outbox set created_at = now() - interval '2 hours'");
        service.cadastrar("22222222222", "Recente", null, null, false);

        limpeza.limpar();

        assertThat(jdbc.queryForList("select payload->'dados'->>'nomeCompleto' from outbox", String.class))
                .containsExactly("Recente");
    }

    private int contar(String tabela) {
        return jdbc.queryForObject("select count(*) from " + tabela, Integer.class);
    }
}
