package activatorrail.bridge;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import java.nio.charset.StandardCharsets;
import java.util.List;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Messages exchanged with the driver, one JSON object per line. */
final class Messages {
    /** The driver closes a connection that sends a longer line, in bytes. */
    static final int LINE_LIMIT = 1 << 20;

    private static final int PROTOCOL_VERSION = 1;
    private static final Logger LOGGER = LoggerFactory.getLogger(Messages.class);

    /** Carries out what the driver asks for. */
    interface Handler {
        void broadcast(@Nullable String author, String text);

        void players(long id);

        void command(long id, String command);

        void stop();
    }

    private Messages() {
    }

    static JsonObject hello(boolean ready, boolean stopping, @Nullable PlayerCount players) {
        JsonObject message = message("hello");
        message.addProperty("version", PROTOCOL_VERSION);
        message.addProperty("ready", ready);
        message.addProperty("stopping", stopping);
        if (players != null) {
            message.add("players", withCount(new JsonObject(), players));
        }
        return message;
    }

    static JsonObject playerCount(PlayerCount players) {
        return withCount(message("player_count"), players);
    }

    static JsonObject ready() {
        return message("ready");
    }

    static JsonObject chat(String name, String uuid, String text) {
        JsonObject message = message("chat");
        message.addProperty("name", name);
        message.addProperty("uuid", uuid);
        message.addProperty("text", text);
        return message;
    }

    static JsonObject join(String name) {
        return message("join", "name", name);
    }

    static JsonObject leave(String name) {
        return message("leave", "name", name);
    }

    static JsonObject death(String text) {
        return message("death", "text", text);
    }

    static JsonObject advancement(String text) {
        return message("advancement", "text", text);
    }

    static JsonObject stopRequested() {
        return message("stop_requested");
    }

    static JsonObject reply(long id, List<String> lines) {
        JsonArray array = new JsonArray();
        lines.forEach(array::add);
        JsonObject message = message("reply");
        message.addProperty("id", id);
        message.add("lines", array);
        if (message.toString().getBytes(StandardCharsets.UTF_8).length > LINE_LIMIT) {
            return failure(id, "the output is too long");
        }
        return message;
    }

    static JsonObject failure(long id, String error) {
        JsonObject message = message("reply");
        message.addProperty("id", id);
        message.addProperty("error", error);
        return message;
    }

    /** Ignores messages of an unknown type. */
    static void dispatch(JsonObject message, Handler handler) {
        String type = required(message, "type").getAsString();
        switch (type) {
            case "broadcast" -> {
                JsonElement author = message.get("author");
                handler.broadcast(author == null ? null : author.getAsString(),
                    required(message, "text").getAsString());
            }
            case "players" -> handler.players(required(message, "id").getAsLong());
            case "command" -> handler.command(required(message, "id").getAsLong(),
                required(message, "command").getAsString());
            case "stop" -> handler.stop();
            default -> LOGGER.debug("Ignoring a message of unknown type {}", type);
        }
    }

    private static JsonObject withCount(JsonObject message, PlayerCount players) {
        message.addProperty("online", players.online());
        message.addProperty("max", players.max());
        return message;
    }

    private static JsonElement required(JsonObject message, String field) {
        JsonElement value = message.get(field);
        if (value == null) {
            throw new IllegalArgumentException("the field \"" + field + "\" is missing");
        }
        return value;
    }

    private static JsonObject message(String type) {
        JsonObject message = new JsonObject();
        message.addProperty("type", type);
        return message;
    }

    private static JsonObject message(String type, String field, String value) {
        JsonObject message = message(type);
        message.addProperty(field, value);
        return message;
    }
}
