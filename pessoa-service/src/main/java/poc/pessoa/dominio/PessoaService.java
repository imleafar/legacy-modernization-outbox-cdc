package poc.pessoa.dominio;

import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import poc.pessoa.evento.EventoPessoa;
import poc.pessoa.outbox.OutboxPublicador;

/**
 * O coração do padrão. Cada método é UMA transação local que grava o dado e o evento.
 *
 * <p>Não há chamada ao Kafka aqui. Gravar no banco e publicar no broker seriam duas escritas
 * em sistemas diferentes (dual write): uma queda entre elas perderia o evento ou publicaria
 * algo que nunca aconteceu.
 */
@Service
public class PessoaService {

    private final PessoaRepository pessoas;
    private final OutboxPublicador outbox;

    public PessoaService(PessoaRepository pessoas, OutboxPublicador outbox) {
        this.pessoas = pessoas;
        this.outbox = outbox;
    }

    @Transactional
    public Pessoa cadastrar(String cpf, String nome, String email, String telefone, boolean simularFalha) {
        Pessoa pessoa = pessoas.save(new Pessoa(cpf, nome, email, telefone));
        outbox.registrar(EventoPessoa.cadastrada(pessoa));
        falharSe(simularFalha);
        return pessoa;
    }

    @Transactional
    public Pessoa alterar(UUID id, String nome, String email, String telefone, boolean simularFalha) {
        Pessoa pessoa = buscar(id);
        pessoa.alterar(nome, email, telefone);
        outbox.registrar(EventoPessoa.alterada(pessoa));
        falharSe(simularFalha);
        return pessoa;
    }

    @Transactional
    public void remover(UUID id, boolean simularFalha) {
        Pessoa pessoa = buscar(id);
        pessoas.delete(pessoa);
        outbox.registrar(EventoPessoa.removida(pessoa));
        falharSe(simularFalha);
    }

    private Pessoa buscar(UUID id) {
        return pessoas.findById(id).orElseThrow(() -> new PessoaNaoEncontradaException(id));
    }

    /**
     * O flush é essencial para a prova: sem ele o Hibernate nem teria enviado os comandos, e o
     * rollback não desfaria nada. Com ele, as linhas já estão no PostgreSQL (e no WAL), mas a
     * decodificação lógica só entrega transações commitadas, então o Debezium nunca as vê.
     */
    private void falharSe(boolean simularFalha) {
        if (simularFalha) {
            pessoas.flush();
            throw new FalhaSimuladaException();
        }
    }
}
