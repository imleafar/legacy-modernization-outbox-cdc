package poc.cadastro.dominio;

import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class EventosProcessados {

    private final JdbcTemplate jdbc;

    public EventosProcessados(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Devolve false se o evento já foi processado.
     *
     * <p>Um único INSERT, e não "SELECT e depois INSERT": se duas instâncias receberem o mesmo
     * evento, a segunda espera na PK até a primeira terminar e então vê o conflito.
     */
    public boolean registrar(UUID eventId, String tipo) {
        return jdbc.update("insert into eventos_processados (event_id, tipo) values (?, ?) on conflict do nothing",
                eventId, tipo) == 1;
    }
}
