package poc.pessoa.dominio;

public class FalhaSimuladaException extends RuntimeException {

    public FalhaSimuladaException() {
        super("Falha simulada depois de gravar pessoa e outbox, antes do commit");
    }
}
