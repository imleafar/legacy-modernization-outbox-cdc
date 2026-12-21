package poc.person.domain;

public class SimulatedFailureException extends RuntimeException {

    public SimulatedFailureException() {
        super("Simulated failure after writing person and outbox, before commit");
    }
}
