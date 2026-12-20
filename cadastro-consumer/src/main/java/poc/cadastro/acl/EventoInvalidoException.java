package poc.cadastro.acl;

/** O evento não pode ser traduzido. Repetir não muda o resultado, então vai direto para a DLT. */
public class EventoInvalidoException extends RuntimeException {

    public EventoInvalidoException(String mensagem) {
        super(mensagem);
    }

    public EventoInvalidoException(String mensagem, Throwable causa) {
        super(mensagem, causa);
    }
}
