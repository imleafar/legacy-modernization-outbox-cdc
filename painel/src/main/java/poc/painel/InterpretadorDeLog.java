package poc.painel;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Transforma as linhas de log dos serviços em eventos. Linhas sem interesse devolvem vazio. */
final class InterpretadorDeLog {

    private static final Pattern PRODUTOR =
            Pattern.compile(" : (COMMIT|ROLLBACK)\\s+evento=(\\S+) tipo=(\\S+) chave=(\\S+)");
    private static final Pattern CONSUMIDOR =
            Pattern.compile(" : (RECEBIDA|PROCESSADA|DUPLICADA|TOMBSTONE|FALHA|DLT)\\s+(\\S+-\\d+@\\d+)(.*)");
    private static final Pattern TENTATIVA = Pattern.compile("tentativa=(\\d+)");
    private static final Pattern TIPO = Pattern.compile(" tipo=(\\S+) evento=");
    private static final Pattern CHAVE = Pattern.compile("^ chave=(\\S+)");
    private static final Pattern MOTIVO = Pattern.compile("motivo=\"(.*?)\"?$");

    record Linha(String tipo, Map<String, Object> dados) {
    }

    private InterpretadorDeLog() {
    }

    static Optional<Linha> interpretar(String linha) {
        Matcher m = PRODUTOR.matcher(linha);
        if (m.find()) {
            return Optional.of(new Linha(m.group(1).toLowerCase(), Map.of(
                    "eventoId", m.group(2), "tipoEvento", m.group(3), "chave", m.group(4))));
        }
        m = CONSUMIDOR.matcher(linha);
        if (m.find()) {
            Map<String, Object> dados = new LinkedHashMap<>();
            dados.put("desfecho", m.group(1));
            dados.put("posicao", m.group(2));
            Matcher tentativa = TENTATIVA.matcher(m.group(3));
            if (tentativa.find()) {
                dados.put("tentativa", Integer.valueOf(tentativa.group(1)));
            }
            // Só fazem falta para mensagens publicadas antes de o painel subir.
            Matcher tipo = TIPO.matcher(m.group(3));
            if (tipo.find()) {
                dados.put("tipoEvento", tipo.group(1));
            }
            Matcher chave = CHAVE.matcher(m.group(3));
            if (chave.find()) {
                dados.put("chave", chave.group(1));
            }
            Matcher motivo = MOTIVO.matcher(m.group(3));
            if (motivo.find()) {
                dados.put("motivo", motivo.group(1));
            }
            return Optional.of(new Linha("consumidor", dados));
        }
        return Optional.empty();
    }
}
