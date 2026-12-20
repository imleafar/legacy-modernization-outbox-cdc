package poc.pessoa.api;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import poc.pessoa.dominio.FalhaSimuladaException;
import poc.pessoa.dominio.PessoaNaoEncontradaException;

@RestControllerAdvice
public class ErrosHandler {

    @ExceptionHandler
    ProblemDetail naoEncontrada(PessoaNaoEncontradaException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
    }

    @ExceptionHandler
    ProblemDetail falhaSimulada(FalhaSimuladaException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.INTERNAL_SERVER_ERROR, e.getMessage());
    }

    @ExceptionHandler
    ProblemDetail dadoConflitante(DataIntegrityViolationException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, "Dados violam uma restrição do banco (CPF já cadastrado?)");
    }

    @ExceptionHandler
    ProblemDetail alteracaoConcorrente(OptimisticLockingFailureException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, "A pessoa foi alterada por outra transação; tente de novo");
    }
}
