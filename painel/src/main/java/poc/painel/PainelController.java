package poc.painel;

import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
@RequestMapping("/api")
public class PainelController {

    /** Enviado por scripts/comum.sh. nivel: cenario, titulo, ok, falha ou fim. */
    public record Passo(String nivel, String texto) {
    }

    private final Barramento barramento;

    public PainelController(Barramento barramento) {
        this.barramento = barramento;
    }

    @PostMapping("/passos")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void passo(@RequestBody Passo passo) {
        barramento.publicar("passo", Map.of("nivel", passo.nivel(), "texto", passo.texto()));
    }

    @GetMapping("/historico")
    Barramento.Historico historico() {
        return barramento.historico();
    }

    @GetMapping(path = "/eventos", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    SseEmitter eventos() {
        return barramento.conectar();
    }
}
