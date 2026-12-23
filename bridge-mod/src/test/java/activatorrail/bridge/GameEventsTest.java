package activatorrail.bridge;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.mojang.brigadier.CommandDispatcher;
import com.mojang.brigadier.builder.LiteralArgumentBuilder;
import org.junit.jupiter.api.Test;

class GameEventsTest {
    private static final int OPERATOR = 4;
    private static final int PLAYER = 0;

    private final CommandDispatcher<Integer> dispatcher = new CommandDispatcher<>();

    GameEventsTest() {
        dispatcher.register(command("stop").requires(permission -> permission >= OPERATOR));
        dispatcher.register(command("stopsound"));
        dispatcher.register(command("say").then(command("stop")));
    }

    @Test
    void stopIsRecognizedWhenTheSourceMayRunIt() {
        assertTrue(stops("stop", OPERATOR));
        assertFalse(stops("stop", PLAYER));
    }

    @Test
    void commandsThatWouldNotStopTheServerAreIgnored() {
        assertFalse(stops("stop now", OPERATOR));
        assertFalse(stops("stopsound", OPERATOR));
        assertFalse(stops("say stop", OPERATOR));
        assertFalse(stops("", OPERATOR));
    }

    private static LiteralArgumentBuilder<Integer> command(String name) {
        return LiteralArgumentBuilder.<Integer>literal(name).executes(context -> 1);
    }

    private boolean stops(String command, int permission) {
        return GameEvents.isPermittedStop(dispatcher.parse(command, permission));
    }
}
