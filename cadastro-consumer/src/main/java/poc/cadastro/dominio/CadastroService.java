package poc.cadastro.dominio;

import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class CadastroService {

    private final EventosProcessados eventosProcessados;
    private final ParticipanteRepository participantes;

    public CadastroService(EventosProcessados eventosProcessados, ParticipanteRepository participantes) {
        this.eventosProcessados = eventosProcessados;
        this.participantes = participantes;
    }

    /**
     * O registro de idempotência e o dado de negócio ficam na MESMA transação. Se fossem duas,
     * uma queda no meio deixaria o evento marcado sem efeito (perda) ou aplicado sem marca
     * (duplicidade).
     *
     * @return false se o evento era duplicado e foi ignorado
     */
    @Transactional
    public boolean processar(UUID eventId, String tipo, ComandoCadastro comando) {
        if (!eventosProcessados.registrar(eventId, tipo)) {
            return false;
        }
        switch (comando) {
            // Upsert: o evento traz o estado completo, então não dependemos de ter visto o anterior.
            case ComandoCadastro.SalvarParticipante salvar -> {
                Participante participante = participantes.findByPessoaOrigemId(salvar.pessoaOrigemId())
                        .orElseGet(() -> new Participante(salvar.pessoaOrigemId()));
                participante.aplicar(salvar);
                participantes.save(participante);
            }
            case ComandoCadastro.RemoverParticipante remover ->
                    participantes.deleteByPessoaOrigemId(remover.pessoaOrigemId());
        }
        return true;
    }
}
