package activatorrail.bridge;

import com.google.gson.JsonObject;
import com.mojang.logging.LogUtils;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import net.minecraft.ChatFormatting;
import net.minecraft.commands.CommandSource;
import net.minecraft.commands.CommandSourceStack;
import net.minecraft.network.chat.Component;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.TickTask;
import org.slf4j.Logger;

/** Carries out the driver's messages on the server thread. */
final class GameActions implements Messages.Handler {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final int CONSOLE_PERMISSION = 4;

    private final MinecraftServer server;
    private final ActivatorRailBridge bridge;
    private final Set<CompletableFuture<List<String>>> requests = ConcurrentHashMap.newKeySet();
    private volatile boolean refusing;

    GameActions(MinecraftServer server, ActivatorRailBridge bridge) {
        this.server = server;
        this.bridge = bridge;
    }

    @Override
    public void broadcast(@Nullable String author, String text) {
        Component message = author == null
            ? literal(text)
            : Component.empty()
                .append(Component.literal("[Discord] ").withStyle(ChatFormatting.DARK_GRAY))
                .append(literal("<" + author + "> " + text));
        onServerThread(() -> server.getPlayerList().broadcastSystemMessage(message, false));
    }

    @Override
    public void players(long id) {
        answer(id, () -> server.getPlayerList().getPlayers().stream()
            .filter(GameEvents::isRealPlayer)
            .map(player -> player.getGameProfile().getName())
            .toList());
    }

    @Override
    public void command(long id, String command) {
        answer(id, () -> {
            CommandOutput output = new CommandOutput();
            CapturingSource source = new CapturingSource(output, server.createCommandSourceStack());
            server.getCommands().performPrefixedCommand(source, command);
            if (source.failed) {
                throw new RequestFailedException(String.join("\n", output.lines));
            }
            return output.lines;
        });
    }

    @Override
    public void stop() {
        bridge.markStopping();
        onServerThread(() -> server.halt(false));
    }

    /** Fails the requests that are waiting, and all later ones. */
    void refuseRequests() {
        refusing = true;
        requests.forEach(GameActions::refuse);
    }

    /** Drops the requests of an earlier connection, as a restarted driver reuses their ids. */
    void forgetRequests() {
        requests.forEach(request -> request.cancel(false));
    }

    private void answer(long id, Supplier<List<String>> work) {
        if (!bridge.isReady()) {
            bridge.send(Messages.failure(id, "the server is still starting"));
            return;
        }
        CompletableFuture<List<String>> request = new CompletableFuture<>();
        requests.add(request);
        request.whenComplete((lines, error) -> {
            requests.remove(request);
            if (error == null) {
                bridge.send(Messages.reply(id, lines));
            } else if (!(error instanceof CancellationException)) {
                bridge.send(failure(id, error));
            }
        });
        if (refusing || !server.isRunning()) {
            refuse(request);
        } else {
            request.completeAsync(() -> {
                if (server.isStopped() || !server.isRunning()) {
                    throw stoppingError();
                }
                return work.get();
            }, this::onServerThread);
        }
    }

    private static void refuse(CompletableFuture<List<String>> request) {
        request.completeExceptionally(stoppingError());
    }

    private static RequestFailedException stoppingError() {
        return new RequestFailedException("the server is stopping");
    }

    private static JsonObject failure(long id, Throwable error) {
        Throwable cause = error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
        if (cause instanceof RequestFailedException) {
            return Messages.failure(id, cause.getMessage());
        }
        LOGGER.error("Cannot carry out a request from the driver", cause);
        return Messages.failure(id, cause.toString());
    }

    /** Unlike {@link MinecraftServer#execute}, never runs the task on the calling thread, even once stopped. */
    private void onServerThread(Runnable task) {
        server.tell(new TickTask(server.getTickCount(), task));
    }

    /** Clients treat the section sign as the start of a formatting code, even in literal text. */
    private static Component literal(String text) {
        return Component.literal(text.replace("\u00a7", ""));
    }

    private static final class RequestFailedException extends RuntimeException {
        RequestFailedException(String message) {
            super(message);
        }
    }

    private static final class CommandOutput implements CommandSource {
        private final List<String> lines = new ArrayList<>();

        @Override
        public void sendSystemMessage(Component message) {
            message.getString().lines().forEach(lines::add);
        }

        @Override
        public boolean acceptsSuccess() {
            return true;
        }

        @Override
        public boolean acceptsFailure() {
            return true;
        }

        @Override
        public boolean shouldInformAdmins() {
            return true;
        }
    }

    /** The console, but remembering failures, which Minecraft otherwise only reports as text. */
    private static final class CapturingSource extends CommandSourceStack {
        private boolean failed;

        CapturingSource(CommandOutput output, CommandSourceStack console) {
            super(output, console.getPosition(), console.getRotation(), console.getLevel(), CONSOLE_PERMISSION,
                console.getTextName(), console.getDisplayName(), console.getServer(), null);
        }

        @Override
        public void sendFailure(Component message) {
            failed = true;
            super.sendFailure(message);
        }
    }
}
