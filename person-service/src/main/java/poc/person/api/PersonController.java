package poc.person.api;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import poc.person.domain.Person;
import poc.person.domain.PersonService;

/** {@code ?simulateFailure=true} exists only for the POC: it forces the rollback in scenario 2. */
@RestController
@RequestMapping("/people")
public class PersonController {

    public record NewPerson(
            @NotBlank @Pattern(regexp = "\\d{11}", message = "must have 11 digits") String document,
            @NotBlank String name, String email, String phone) {
    }

    public record PersonUpdate(@NotBlank String name, String email, String phone) {
    }

    public record PersonResponse(UUID id, String document, String name, String email, String phone) {
        static PersonResponse of(Person p) {
            return new PersonResponse(p.getId(), p.getDocument(), p.getName(), p.getEmail(), p.getPhone());
        }
    }

    private final PersonService service;

    public PersonController(PersonService service) {
        this.service = service;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public PersonResponse register(@Valid @RequestBody NewPerson p,
                                   @RequestParam(defaultValue = "false") boolean simulateFailure) {
        return PersonResponse.of(service.register(p.document(), p.name(), p.email(), p.phone(), simulateFailure));
    }

    @PutMapping("/{id}")
    public PersonResponse update(@PathVariable UUID id, @Valid @RequestBody PersonUpdate p,
                                 @RequestParam(defaultValue = "false") boolean simulateFailure) {
        return PersonResponse.of(service.update(id, p.name(), p.email(), p.phone(), simulateFailure));
    }

    @DeleteMapping("/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void remove(@PathVariable UUID id, @RequestParam(defaultValue = "false") boolean simulateFailure) {
        service.remove(id, simulateFailure);
    }
}
