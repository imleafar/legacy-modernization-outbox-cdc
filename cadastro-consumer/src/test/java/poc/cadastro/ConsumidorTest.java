package poc.cadastro;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.MountableFile;

/** Publica direto no Kafka, no mesmo formato que o EventRouter produz. */
@SpringBootTest(properties = "cadastro.retry.intervalo-inicial=100ms")
class ConsumidorTest {

    static final String TOPICO = "outbox.event.Pessoa";
    static final String DLT = TOPICO + ".DLT";

    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16.16-alpine")
            .withCopyFileToContainer(MountableFile.forHostPath("../infra/postgres/01-init.sql"),
                    "/docker-entrypoint-initdb.d/01-init.sql");
    static final KafkaContainer kafkaContainer = new KafkaContainer("apache/kafka:4.3.2");

    static Admin admin;

    @DynamicPropertySource
    static void propriedades(DynamicPropertyRegistry registry) throws Exception {
        postgres.start();
        kafkaContainer.start();
        admin = Admin.create(Map.of("bootstrap.servers", kafkaContainer.getBootstrapServers()));
        // Uma partição: prova que a mensagem seguinte passa pela MESMA partição da inválida.
        admin.createTopics(List.of(new NewTopic(TOPICO, 1, (short) 1), new NewTopic(DLT, 1, (short) 1))).all().get();
        registry.add("spring.kafka.bootstrap-servers", kafkaContainer::getBootstrapServers);
        registry.add("spring.datasource.url", () ->
                "jdbc:postgresql://%s:%d/cadastro_db".formatted(postgres.getHost(), postgres.getMappedPort(5432)));
    }

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired JdbcTemplate jdbc;

    final UUID pessoa = UUID.randomUUID();

    @BeforeEach
    void limparTabelas() {
        jdbc.execute("truncate participante, eventos_processados");
    }

    @Test
    void mensagemRepetidaNaoTemEfeitoDuplicado() throws Exception {
        UUID evento1 = UUID.randomUUID();
        publicar(evento1, "PessoaCadastrada", v1("Nome antigo"));
        publicar(UUID.randomUUID(), "PessoaAlterada", v1("Nome novo"));
        // Sem idempotência, esta reentrega devolveria o nome antigo.
        publicar(evento1, "PessoaCadastrada", v1("Nome antigo"));
        aguardarTudoConsumido();

        assertThat(nomes()).containsExactly("NOME NOVO");
        assertThat(contar("eventos_processados")).isEqualTo(2);
    }

    @Test
    void traduzParaOModeloInternoNasDuasVersoes() throws Exception {
        publicar(UUID.randomUUID(), "PessoaCadastrada", v1("  João  da Conceição "));
        aguardarTudoConsumido();
        assertThat(jdbc.queryForMap("select nome_normalizado, contato from participante"))
                .containsEntry("nome_normalizado", "JOAO DA CONCEICAO")
                .containsEntry("contato", "a@x.com | 1199");

        publicar(UUID.randomUUID(), "PessoaAlterada", """
                {"versao":2,"dados":{"pessoaId":"%s","documento":"123","nomeCompleto":"João",
                 "contatos":[{"tipo":"TELEFONE","valor":"2188"},{"tipo":"EMAIL","valor":"b@x.com"}]}}""".formatted(pessoa));
        aguardarTudoConsumido();
        assertThat(jdbc.queryForObject("select contato from participante", String.class)).isEqualTo("b@x.com | 2188");
    }

    @Test
    void mensagensInvalidasVaoParaDltSemTravarAParticao() throws Exception {
        long dltAntes = fim(DLT);
        publicar(UUID.randomUUID(), "PessoaCadastrada", "{quebrado");
        publicar(UUID.randomUUID(), "PessoaCadastrada", "{\"versao\":99,\"dados\":{}}");
        publicar(UUID.randomUUID(), "PessoaCadastrada", v1("Depois do erro"));
        aguardarTudoConsumido();

        assertThat(fim(DLT) - dltAntes).isEqualTo(2);
        assertThat(nomes()).containsExactly("DEPOIS DO ERRO");
    }

    @Test
    void falhaAoGravarDesfazTambemORegistroDeIdempotencia() throws Exception {
        long dltAntes = fim(DLT);
        // Nome maior que a coluna: traduz bem, mas o banco recusa dentro da transação.
        publicar(UUID.randomUUID(), "PessoaCadastrada", v1("x".repeat(201)));
        aguardarTudoConsumido();

        assertThat(fim(DLT) - dltAntes).isEqualTo(1);
        // Se a marca tivesse ficado, reprocessar a DLT ignoraria o evento como "duplicado".
        assertThat(contar("eventos_processados")).isZero();
    }

    @Test
    void alteracoesSeguidasDaMesmaPessoaTerminamNoUltimoEstado() throws Exception {
        for (int i = 1; i <= 20; i++) {
            publicar(UUID.randomUUID(), "PessoaAlterada", v1("Nome " + i));
        }
        aguardarTudoConsumido();
        assertThat(nomes()).containsExactly("NOME 20");

        publicar(UUID.randomUUID(), "PessoaRemovida", "{\"versao\":1,\"dados\":{\"pessoaId\":\"%s\"}}".formatted(pessoa));
        aguardarTudoConsumido();
        assertThat(contar("participante")).isZero();
    }

    private String v1(String nome) {
        return """
                {"versao":1,"dados":{"pessoaId":"%s","documento":"123","nomeCompleto":"%s","email":"a@x.com","telefone":"1199"}}"""
                .formatted(pessoa, nome);
    }

    private void publicar(UUID eventId, String tipo, String payload) throws Exception {
        var msg = new ProducerRecord<>(TOPICO, pessoa.toString(), payload);
        msg.headers().add("id", eventId.toString().getBytes(UTF_8)).add("type", tipo.getBytes(UTF_8));
        kafka.send(msg).get();
    }

    /** O offset confirmado alcançou o fim do tópico: de quebra, valida o commit manual. */
    private void aguardarTudoConsumido() throws Exception {
        long fim = fim(TOPICO);
        await().atMost(Duration.ofSeconds(30)).until(() -> {
            OffsetAndMetadata offset = admin.listConsumerGroupOffsets("cadastro-consumer")
                    .partitionsToOffsetAndMetadata().get().get(new TopicPartition(TOPICO, 0));
            return offset != null && offset.offset() == fim;
        });
    }

    private long fim(String topico) throws Exception {
        var particao = new TopicPartition(topico, 0);
        return admin.listOffsets(Map.of(particao, OffsetSpec.latest())).partitionResult(particao).get().offset();
    }

    private List<String> nomes() {
        return jdbc.queryForList("select nome_normalizado from participante", String.class);
    }

    private int contar(String tabela) {
        return jdbc.queryForObject("select count(*) from " + tabela, Integer.class);
    }
}
