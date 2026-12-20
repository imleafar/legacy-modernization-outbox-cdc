package poc.painel;

import java.util.Map;

/**
 * Algo observado na arquitetura.
 *
 * @param tipo passo, commit, rollback, kafka, consumidor, container ou metricas
 */
public record Evento(long seq, long ts, String tipo, Map<String, Object> dados) {
}
