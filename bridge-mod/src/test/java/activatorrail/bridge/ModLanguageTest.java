package activatorrail.bridge;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import net.minecraft.locale.Language;
import net.minecraft.network.chat.Component;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ModLanguageTest {
    private static final String VANILLA_KEY = "death.attack.drown";
    private static final String VANILLA_TEXT = "%1$s drowned";

    @TempDir
    Path mods;

    private final Language original = Language.getInstance();

    @AfterEach
    void restoreLanguage() {
        Language.inject(original);
    }

    @Test
    void missingKeyResolves() throws IOException {
        Language language = language(mod("cold", """
            {"item.cold.lamp": "Lamp"}"""));

        assertTrue(language.has("item.cold.lamp"));
        assertEquals("Lamp", language.getOrDefault("item.cold.lamp"));
        assertEquals("Lamp", language.getOrDefault("item.cold.lamp", "fallback"));
        assertFalse(language.has("item.cold.other"));
        assertEquals("item.cold.other", language.getOrDefault("item.cold.other"));
        assertEquals("fallback", language.getOrDefault("item.cold.other", "fallback"));
    }

    @Test
    void existingKeyIsNotOverridden() throws IOException {
        Language language = language(mod("thin", """
            {"death.attack.drown": "%1$s suffocated"}"""));

        assertEquals(VANILLA_TEXT, language.getOrDefault(VANILLA_KEY));
    }

    @Test
    void keyAddedToTheOriginalLaterWins() throws IOException {
        Language language = language(mod("cold", """
            {"item.cold.lamp": "Lamp"}"""));
        original.getLanguageData().put("item.cold.lamp", "Lantern");
        try {
            assertEquals("Lantern", language.getOrDefault("item.cold.lamp"));
        } finally {
            original.getLanguageData().remove("item.cold.lamp");
        }
    }

    @Test
    void malformedFileIsSkippedAndTheOthersStillLoad() throws IOException {
        Path mixed = mod("mixed", "{\"item.mixed.a\": \"A\", \"item.mixed.b\": ");
        Path readable = mixed.resolve("cold/lang/en_us.json");
        Files.createDirectories(readable.getParent());
        Files.writeString(readable, "{\"item.cold.lamp\": \"Lamp\"}");
        Path empty = mod("empty", "");
        Path list = mod("list", "[]");
        Path warm = mod("warm", """
            {"item.warm.fire": "Fire"}""");

        Language language = language(mixed, empty, list, mods.resolve("without-assets"), warm);

        assertFalse(language.has("item.mixed.a"));
        assertEquals("Lamp", language.getOrDefault("item.cold.lamp"));
        assertEquals("Fire", language.getOrDefault("item.warm.fire"));
    }

    @Test
    void placeholdersWorkInAResolvedDeathMessage() throws IOException {
        Component death = Component.translatable("death.attack.cold", "Steve", "Alex");
        assertEquals("death.attack.cold", death.getString());

        Language.inject(language(mod("cold", """
            {"death.attack.cold": "%1$s was frozen by %2$s"}""")));

        assertEquals("Steve was frozen by Alex", death.getString());
    }

    @Test
    void textSentToPlayersStaysTranslatable() throws IOException {
        Component death = Component.translatable("death.attack.cold", "Steve");
        String sent = Component.Serializer.toJson(death);

        Language.inject(language(mod("cold", """
            {"death.attack.cold": "%1$s froze"}""")));

        assertEquals("Steve froze", death.getString());
        assertEquals(sent, Component.Serializer.toJson(death));
    }

    private Language language(Path... assets) {
        Map<String, String> translations = new HashMap<>();
        for (Path directory : List.of(assets)) {
            ModLanguage.addTranslations(directory, translations);
        }
        return new ModLanguage(original, translations);
    }

    private Path mod(String namespace, String language) throws IOException {
        Path assets = mods.resolve(namespace).resolve("assets");
        Path file = assets.resolve(namespace).resolve("lang/en_us.json");
        Files.createDirectories(file.getParent());
        Files.writeString(file, language);
        return assets;
    }
}
