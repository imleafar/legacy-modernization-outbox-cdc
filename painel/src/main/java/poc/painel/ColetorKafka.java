package poc.painel;

import jakarta.annotation.PostConstruct;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Lê os mesmos tópicos que o consumidor da POC, sem interferir nele: usa assign() em vez de
 * subscribe(), então não entra em grupo algum e não grava offset.
 */
@Component
public class ColetorKafka {

    private static final Logger log = LoggerFactory.getLogger(ColetorKafka.class);

    private final Barramento barramento;
    private final String servidores;
    private final List<String> topicos;

    public ColetorKafka(Barramento barramento, @Value("${painel.kafka}") String servidores,
                        @Value("${painel.topicos}") List<String> topicos) {
        this.barramento = barramento;
        this.servidores = servidores;
        this.topicos = topicos;
    }

    @PostConstruct
    void iniciar() {
        Thread.ofPlatform().daemon().name("coletor-kafka").start(() -> {
            while (true) {
                try {
                    observar();
                } catch (Exception e) {
                    log.warn("Coleta do Kafka interrompida, tentando de novo: {}", e.toString());
                    try {
                        Thread.sleep(2000);
                    } catch (InterruptedException i) {
                        return;
                    }
                }
            }
        });
    }

    private void observar() {
        Map<String, Object> config = Map.of("bootstrap.servers", servidores, "auto.offset.reset", "latest");
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            List<TopicPartition> particoes = topicos.stream()
                    .flatMap(t -> consumer.partitionsFor(t).stream())
                    .map(p -> new TopicPartition(p.topic(), p.partition()))
                    .toList();
            consumer.assign(particoes);
            consumer.seekToEnd(particoes);
            while (true) {
                consumer.poll(Duration.ofMillis(500)).forEach(this::publicar);
            }
        }
    }

    private void publicar(ConsumerRecord<String, String> msg) {
        Map<String, String> headers = new LinkedHashMap<>();
        msg.headers().forEach(h -> headers.put(h.key(),
                h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8)));

        Map<String, Object> dados = new LinkedHashMap<>();
        dados.put("posicao", msg.topic() + "-" + msg.partition() + "@" + msg.offset());
        dados.put("topico", msg.topic());
        dados.put("chave", msg.key());
        dados.put("eventoId", headers.get("id"));
        dados.put("tipoEvento", headers.get("type"));
        dados.put("headers", headers);
        dados.put("payload", msg.value());
        barramento.publicar("kafka", dados);
    }
}
