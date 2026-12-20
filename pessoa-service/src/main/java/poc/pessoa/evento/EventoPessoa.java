package poc.pessoa.evento;

import java.time.Instant;
import java.util.UUID;
import poc.pessoa.dominio.Pessoa;

/**
 * Evento de domínio pronto para a outbox: metadados de roteamento + contrato público.
 *
 * <p>O {@link Contrato} é o que os consumidores enxergam. Ele é escrito à mão, com nomes
 * próprios, e não serializa a entidade: assim a tabela pode mudar sem quebrar ninguém.
 */
public record EventoPessoa(UUID pessoaId, String tipo, Contrato contrato) {

    public static final String AGREGADO = "Pessoa";
    private static final int VERSAO_ATUAL = 1;

    public record Contrato(int versao, Instant ocorridoEm, Object dados) {
    }

    /** Estado completo: quem perder um evento se recupera no próximo. */
    public record DadosPessoa(UUID pessoaId, String documento, String nomeCompleto, String email, String telefone) {
    }

    /** Remoção leva só a identidade: não faz sentido espalhar dado pessoal de quem foi removido. */
    public record DadosRemocao(UUID pessoaId) {
    }

    public static EventoPessoa cadastrada(Pessoa p) {
        return criar(p, "PessoaCadastrada", estadoDe(p));
    }

    public static EventoPessoa alterada(Pessoa p) {
        return criar(p, "PessoaAlterada", estadoDe(p));
    }

    public static EventoPessoa removida(Pessoa p) {
        return criar(p, "PessoaRemovida", new DadosRemocao(p.getId()));
    }

    private static DadosPessoa estadoDe(Pessoa p) {
        return new DadosPessoa(p.getId(), p.getCpf(), p.getNome(), p.getEmail(), p.getTelefone());
    }

    private static EventoPessoa criar(Pessoa p, String tipo, Object dados) {
        return new EventoPessoa(p.getId(), tipo, new Contrato(VERSAO_ATUAL, Instant.now(), dados));
    }
}
