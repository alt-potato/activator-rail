package activatorrail.bridge;

import com.mojang.logging.LogUtils;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import net.minecraft.locale.Language;
import net.minecraft.network.chat.FormattedText;
import net.minecraft.util.FormattedCharSequence;
import net.minecraftforge.fml.ModList;
import org.slf4j.Logger;

/** The server's language, with the mods' own English text for keys it lacks. Forge loads that text only on clients. */
final class ModLanguage extends Language {
    private static final Logger LOGGER = LogUtils.getLogger();

    private final Language original;
    private final Map<String, String> translations;

    ModLanguage(Language original, Map<String, String> translations) {
        this.original = original;
        this.translations = translations;
    }

    /** Lasts until the process ends, as only clients ever replace the language again. */
    static void install() {
        Map<String, String> translations = new HashMap<>();
        ModList.get().forEachModFile(file -> addTranslations(file.findResource("assets"), translations));
        Language.inject(new ModLanguage(Language.getInstance(), translations));
        LOGGER.info("Loaded {} translations from mods", translations.size());
    }

    /** Adds the text of every namespace in {@code assets}, keeping what is already in {@code translations}. */
    static void addTranslations(Path assets, Map<String, String> translations) {
        if (!Files.isDirectory(assets)) {
            return;
        }
        try (DirectoryStream<Path> namespaces = Files.newDirectoryStream(assets)) {
            for (Path namespace : namespaces) {
                Path file = namespace.resolve("lang").resolve(DEFAULT + ".json");
                if (Files.isRegularFile(file)) {
                    read(file).forEach(translations::putIfAbsent);
                }
            }
        } catch (IOException | RuntimeException exception) {
            LOGGER.warn("Skipping the translations in {}: {}", assets, exception.toString());
        }
    }

    private static Map<String, String> read(Path file) {
        Map<String, String> translations = new HashMap<>();
        try (InputStream input = Files.newInputStream(file)) {
            loadFromJson(input, translations::put);
        } catch (IOException | RuntimeException exception) {
            LOGGER.warn("Skipping the translations in {}: {}", file, exception.toString());
            return Map.of();
        }
        return translations;
    }

    @Override
    public String getOrDefault(String key, String fallback) {
        return original.has(key) ? original.getOrDefault(key, fallback) : translations.getOrDefault(key, fallback);
    }

    @Override
    public boolean has(String key) {
        return original.has(key) || translations.containsKey(key);
    }

    @Override
    public boolean isDefaultRightToLeft() {
        return original.isDefaultRightToLeft();
    }

    @Override
    public FormattedCharSequence getVisualOrder(FormattedText text) {
        return original.getVisualOrder(text);
    }

    @Override
    public Map<String, String> getLanguageData() {
        return original.getLanguageData();
    }
}
