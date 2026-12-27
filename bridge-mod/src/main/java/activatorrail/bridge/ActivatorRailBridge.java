package activatorrail.bridge;

import com.google.gson.JsonObject;
import java.nio.file.Path;
import net.minecraft.server.MinecraftServer;
import net.minecraftforge.common.MinecraftForge;
import net.minecraftforge.event.server.ServerAboutToStartEvent;
import net.minecraftforge.eventbus.api.SubscribeEvent;
import net.minecraftforge.fml.common.Mod;

/** Connects the server to the driver that launched it, and does nothing without one. */
@Mod("activator_rail_bridge")
public final class ActivatorRailBridge {
    private static final String SOCKET_VARIABLE = "ACTIVATOR_RAIL_BRIDGE";

    private final String socket = System.getenv(SOCKET_VARIABLE);
    private volatile boolean ready;
    private volatile boolean stopping;
    private volatile PlayerCount players;
    private BridgeClient client;

    public ActivatorRailBridge() {
        if (socket != null && !socket.isBlank()) {
            MinecraftForge.EVENT_BUS.register(this);
        }
    }

    @SubscribeEvent
    public void onServerAboutToStart(ServerAboutToStartEvent event) {
        ModLanguage.install();
        MinecraftServer server = event.getServer();
        GameActions actions = new GameActions(server, this);
        client = new BridgeClient(Path.of(socket), () -> {
            actions.forgetRequests();
            return Messages.hello(ready, stopping, players);
        }, message -> Messages.dispatch(message, actions));
        MinecraftForge.EVENT_BUS.register(new GameEvents(this, actions));
        client.start();
    }

    void send(JsonObject message) {
        client.send(message);
    }

    /** Tells the driver if the count has changed. Called on the server thread only. */
    void reportPlayers(PlayerCount count) {
        if (!count.equals(players)) {
            // Before sending, so that a connection made meanwhile starts with it.
            players = count;
            send(Messages.playerCount(count));
        }
    }

    /** Disconnects from the driver for good, once what is queued has been sent. */
    void close() {
        client.close();
    }

    boolean isReady() {
        return ready;
    }

    void markReady() {
        ready = true;
    }

    /** Tells a stop on purpose from a crash, for connections made from now on. */
    void markStopping() {
        stopping = true;
    }
}
