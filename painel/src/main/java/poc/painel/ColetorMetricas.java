package poc.painel;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Contadores do fluxo. Só publica o que mudou desde a última coleta. */
@Component
public class ColetorMetricas {

    private final Barramento barramento;
    private final JdbcTemplate pessoa;
    private final JdbcTemplate cadastro;
    private final JdbcTemplate legado;
    private final Admin kafka;
    private final String grupo;
    private final List<String> topicos;
    private final Map<String, Object> anteriores = new HashMap<>();

    public ColetorMetricas(Barramento barramento,
                           @Value("${painel.postgres}") String postgres,
                           @Value("${painel.kafka}") String servidores,
                           @Value("${painel.grupo-consumidor}") String grupo,
                           @Value("${painel.topicos}") List<String> topicos) {
        this.barramento = barramento;
        this.pessoa = conectar(postgres, "pessoa_db");
        this.cadastro = conectar(postgres, "cadastro_db");
        this.legado = conectar(postgres, "legado_db");
        this.kafka = Admin.create(Map.of("bootstrap.servers", servidores,
                "default.api.timeout.ms", 4000, "request.timeout.ms", 3000));
        this.grupo = grupo;
        this.topicos = topicos;
    }

    @Scheduled(fixedDelay = 1000)
    void bancos() {
        Map<String, Object> m = new LinkedHashMap<>();
        tentar(() -> {
            m.put("outbox", contar(pessoa, "outbox"));
            m.put("pessoa", contar(pessoa, "pessoa"));
            pessoa.query("""
                    select slot_name, active, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint as retido
                    from pg_replication_slots""", rs -> {
                m.put("slot." + rs.getString("slot_name"), rs.getBoolean("active"));
                m.put("wal." + rs.getString("slot_name"), rs.getLong("retido"));
            });
            m.put("acessoCadastro", pessoa.queryForObject(
                    "select rolcanlogin from pg_roles where rolname = 'cadastro_user'", Boolean.class));
        });
        tentar(() -> {
            m.put("participante", contar(cadastro, "participante"));
            m.put("eventosProcessados", contar(cadastro, "eventos_processados"));
        });
        tentar(() -> m.put("tbPes", contar(legado, "tb_pes")));
        publicarMudancas(m);
    }

    @Scheduled(fixedDelay = 1000)
    void kafka() {
        Map<String, Object> m = new LinkedHashMap<>();
        tentar(() -> {
            List<String> todos = topicos.stream().flatMap(t -> List.of(t, t + ".DLT").stream()).toList();
            Map<TopicPartition, OffsetSpec> consulta = kafka.describeTopics(todos).allTopicNames()
                    .get(4, TimeUnit.SECONDS).values().stream()
                    .flatMap(d -> d.partitions().stream().map(p -> new TopicPartition(d.name(), p.partition())))
                    .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
            var fins = kafka.listOffsets(consulta).all().get(4, TimeUnit.SECONDS);
            var confirmados = kafka.listConsumerGroupOffsets(grupo).partitionsToOffsetAndMetadata()
                    .get(4, TimeUnit.SECONDS);

            fins.forEach((tp, fim) -> {
                m.merge("total." + tp.topic(), fim.offset(), (a, b) -> (Long) a + (Long) b);
                if (topicos.contains(tp.topic())) {
                    var confirmado = confirmados.get(tp);
                    m.put("particao." + tp.topic() + "." + tp.partition(), fim.offset());
                    m.merge("lag." + tp.topic(), fim.offset() - (confirmado == null ? 0 : confirmado.offset()),
                            (a, b) -> (Long) a + (Long) b);
                }
            });
        });
        publicarMudancas(m);
    }

    private synchronized void publicarMudancas(Map<String, Object> atuais) {
        Map<String, Object> mudancas = new LinkedHashMap<>();
        atuais.forEach((k, v) -> {
            if (!v.equals(anteriores.put(k, v))) {
                mudancas.put(k, v);
            }
        });
        if (!mudancas.isEmpty()) {
            barramento.publicar("metricas", mudancas);
        }
    }

    private static Long contar(JdbcTemplate jdbc, String tabela) {
        return jdbc.queryForObject("select count(*) from " + tabela, Long.class);
    }

    private interface Coleta {
        void executar() throws Exception;
    }

    /** Componente fora do ar é parte da demonstração: o valor antigo fica e o container aparece parado. */
    private static void tentar(Coleta coleta) {
        try {
            coleta.executar();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            // tenta de novo no próximo ciclo
        }
    }

    private static JdbcTemplate conectar(String postgres, String banco) {
        var config = new HikariConfig();
        config.setPoolName("painel-" + banco);
        config.setJdbcUrl("jdbc:postgresql://" + postgres + "/" + banco);
        config.setUsername("painel");
        config.setPassword("painel");
        config.setMaximumPoolSize(1);
        config.setReadOnly(true);
        config.setConnectionTimeout(2000);
        config.setInitializationFailTimeout(-1);   // sobe mesmo com o banco fora
        return new JdbcTemplate(new HikariDataSource(config));
    }
}
