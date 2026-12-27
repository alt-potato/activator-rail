package activatorrail.bridge;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class MessagesTest {
    @Test
    void messagesMatchTheDocumentedJson() {
        assertJson("""
            {"type":"hello","version":1,"ready":true,"stopping":false}""", Messages.hello(true, false, null));
        assertJson("""
            {"type":"hello","version":1,"ready":true,"stopping":false,"players":{"online":3,"max":10}}""",
            Messages.hello(true, false, new PlayerCount(3, 10)));
        assertJson("""
            {"type":"player_count","online":3,"max":10}""", Messages.playerCount(new PlayerCount(3, 10)));
        assertJson("""
            {"type":"ready"}""", Messages.ready());
        assertJson("""
            {"type":"chat","name":"Steve","uuid":"8667ba71-b85a-4004-af54-457a9734eed7","text":"hi"}""",
            Messages.chat("Steve", "8667ba71-b85a-4004-af54-457a9734eed7", "hi"));
        assertJson("""
            {"type":"join","name":"Steve"}""", Messages.join("Steve"));
        assertJson("""
            {"type":"leave","name":"Steve"}""", Messages.leave("Steve"));
        assertJson("""
            {"type":"death","text":"Steve fell from a high place"}""",
            Messages.death("Steve fell from a high place"));
        assertJson("""
            {"type":"advancement","text":"Steve has made the advancement [Stone Age]"}""",
            Messages.advancement("Steve has made the advancement [Stone Age]"));
        assertJson("""
            {"type":"stop_requested"}""", Messages.stopRequested());
        assertJson("""
            {"type":"reply","id":7,"lines":["Steve","Alex"]}""", Messages.reply(7, List.of("Steve", "Alex")));
        assertJson("""
            {"type":"reply","id":8,"error":"unknown command"}""", Messages.failure(8, "unknown command"));

        assertEquals("broadcast Alex: hello", dispatch("""
            {"type":"broadcast","author":"Alex","text":"hello"}"""));
        assertEquals("broadcast null: restarting soon", dispatch("""
            {"type":"broadcast","text":"restarting soon"}"""));
        assertEquals("players 7", dispatch("""
            {"type":"players","id":7}"""));
        assertEquals("command 8: time set day", dispatch("""
            {"type":"command","id":8,"command":"time set day"}"""));
        assertEquals("stop", dispatch("""
            {"type":"stop"}"""));
    }

    @Test
    void unknownMessagesAreIgnored() {
        assertEquals("", dispatch("""
            {"type":"dance","style":"polka"}"""));
    }

    @Test
    void incompleteMessagesAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> dispatch("""
            {"type":"command","id":8}"""));
        assertThrows(IllegalArgumentException.class, () -> dispatch("{}"));
    }

    @Test
    void replyOverTheLineLimitBecomesAnError() {
        List<String> lines = List.of("\u00e9".repeat(Messages.LINE_LIMIT / 2));
        assertJson("""
            {"type":"reply","id":9,"error":"the output is too long"}""", Messages.reply(9, lines));
    }

    private static void assertJson(String expected, JsonObject message) {
        assertEquals(expected, message.toString());
    }

    private static String dispatch(String json) {
        List<String> calls = new ArrayList<>();
        Messages.dispatch(JsonParser.parseString(json).getAsJsonObject(), new Messages.Handler() {
            @Override
            public void broadcast(String author, String text) {
                calls.add("broadcast " + author + ": " + text);
            }

            @Override
            public void players(long id) {
                calls.add("players " + id);
            }

            @Override
            public void command(long id, String command) {
                calls.add("command " + id + ": " + command);
            }

            @Override
            public void stop() {
                calls.add("stop");
            }
        });
        return String.join("\n", calls);
    }
}
