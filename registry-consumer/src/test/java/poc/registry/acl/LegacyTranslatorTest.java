package poc.registry.acl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import poc.registry.domain.RegistryCommand.RemoveParticipant;
import poc.registry.domain.RegistryCommand.SaveParticipant;
import tools.jackson.databind.json.JsonMapper;

class LegacyTranslatorTest {

    final LegacyTranslator translator = new LegacyTranslator(JsonMapper.builder().build());

    @Test
    void translatesColumnsToTheInternalModel() {
        var command = (SaveParticipant) translator.translate(change("u", 10, "A")).command();

        assertThat(command.normalizedName()).isEqualTo("JOSE");
        assertThat(command.contact()).isEqualTo("j@x.com | 11 9999");
    }

    @Test
    void softAndHardDeleteAreBothRemoval() {
        var soft = translator.translate(change("u", 10, "I")).command();
        var hard = translator.translate("""
                {"op":"d","before":{"cd_pes":1},"after":null,"source":{"lsn":11}}""").command();

        assertThat(soft).isInstanceOf(RemoveParticipant.class).isEqualTo(hard);
    }

    @Test
    void eventIdIsDeterministicPerWalPosition() {
        var original = translator.translate(change("u", 10, "A")).eventId();

        assertThat(translator.translate(change("u", 10, "A")).eventId()).isEqualTo(original);
        assertThat(translator.translate(change("u", 11, "A")).eventId()).isNotEqualTo(original);
    }

    @Test
    void columnRenamedInTheLegacyIsATranslationError() {
        assertThatThrownBy(() -> translator.translate(change("u", 10, "A").replace("nm_pes", "nm_person")))
                .isInstanceOf(InvalidEventException.class).hasMessageContaining("nm_pes");
    }

    private static String change(String op, long lsn, String status) {
        return """
                {"op":"%s","source":{"lsn":%d},"before":null,"after":{"cd_pes":1,"nr_doc":"123","nm_pes":" José ",
                 "ds_eml":"j@x.com","nr_ddd":"11","nr_tel":"9999","st_reg":"%s"}}""".formatted(op, lsn, status);
    }
}
