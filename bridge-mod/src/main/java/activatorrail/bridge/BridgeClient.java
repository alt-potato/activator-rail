package activatorrail.bridge;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.BufferedReader;
import java.io.IOException;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Keeps a connection to the driver open, retrying until {@link #close()}. */
final class BridgeClient implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(BridgeClient.class);
    private static final long RETRY_MILLIS = 2000;
    private static final long CLOSE_STEP_MILLIS = 500;
    private static final int QUEUE_CAPACITY = 256;
    /** Queued behind the last message to send. */
    private static final JsonObject END = new JsonObject();

    private final Path socket;
    private final Supplier<JsonObject> hello;
    private final Consumer<JsonObject> onMessage;
    private final Thread connecting = daemonThread("Activator Rail bridge", this::keepConnected);
    /** The queue of the current connection, or null while disconnected. */
    private volatile BlockingQueue<JsonObject> outgoing;
    private volatile boolean closing;
    private boolean connectionLogged;

    /** Calls {@code hello} for each connection and {@code onMessage} for each message, both off the calling thread. */
    BridgeClient(Path socket, Supplier<JsonObject> hello, Consumer<JsonObject> onMessage) {
        this.socket = socket;
        this.hello = hello;
        this.onMessage = onMessage;
    }

    void start() {
        LOGGER.info("Connecting to the driver at {}", socket);
        connecting.start();
    }

    /** Queues {@code message} without waiting, or drops it if the driver is disconnected or not keeping up. */
    void send(JsonObject message) {
        BlockingQueue<JsonObject> queue = outgoing;
        if (queue != null && !queue.offer(message)) {
            LOGGER.debug("Dropping a message, as the driver is not keeping up");
        }
    }

    /** Disconnects for good, after waiting up to a second for queued messages to be written. */
    @Override
    public void close() {
        closing = true;
        BlockingQueue<JsonObject> queue = outgoing;
        try {
            if (queue != null && queue.offer(END, CLOSE_STEP_MILLIS, TimeUnit.MILLISECONDS)) {
                connecting.join(CLOSE_STEP_MILLIS);
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
        connecting.interrupt();
    }

    private void keepConnected() {
        try {
            while (!closing) {
                try (SocketChannel channel = SocketChannel.open(UnixDomainSocketAddress.of(socket))) {
                    serve(channel);
                } catch (IOException exception) {
                    LOGGER.debug("Not connected to the driver: {}", exception.toString());
                }
                if (connectionLogged) {
                    LOGGER.info("Disconnected from the driver");
                    connectionLogged = false;
                }
                if (!closing) {
                    Thread.sleep(RETRY_MILLIS);
                }
            }
        } catch (InterruptedException closed) {
            LOGGER.debug("Interrupted while closing the connection to the driver");
        }
    }

    private void serve(SocketChannel channel) throws IOException, InterruptedException {
        BlockingQueue<JsonObject> queue = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
        Thread writer = daemonThread("Activator Rail bridge writer", () -> writeMessages(channel, queue));
        // Before the hello is made, so that no change after it goes unsent.
        outgoing = queue;
        try {
            write(channel, hello.get());
            writer.start();
            readMessages(channel);
        } finally {
            outgoing = null;
            channel.close();
            writer.interrupt();
            writer.join();
        }
    }

    private void readMessages(SocketChannel channel) throws IOException {
        BufferedReader reader = new BufferedReader(Channels.newReader(channel, StandardCharsets.UTF_8));
        String line;
        while ((line = reader.readLine()) != null) {
            try {
                onMessage.accept(JsonParser.parseString(line).getAsJsonObject());
            } catch (RuntimeException exception) {
                LOGGER.warn("Ignoring an invalid message from the driver: {}", exception.toString());
            }
        }
    }

    private void writeMessages(SocketChannel channel, BlockingQueue<JsonObject> queue) {
        long connectedAt = System.nanoTime();
        try (channel) {
            while (true) {
                JsonObject message = queue.poll(RETRY_MILLIS, TimeUnit.MILLISECONDS);
                if (message == END) {
                    return;
                }
                if (message != null) {
                    write(channel, message);
                }
                // A driver that refuses the connection closes it at once, on every retry.
                if (!connectionLogged && System.nanoTime() - connectedAt >= TimeUnit.MILLISECONDS.toNanos(RETRY_MILLIS)) {
                    LOGGER.info("Connected to the driver");
                    connectionLogged = true;
                }
            }
        } catch (IOException exception) {
            LOGGER.debug("Cannot write to the driver: {}", exception.toString());
        } catch (InterruptedException disconnected) {
            LOGGER.debug("Stopped writing to the driver");
        }
    }

    private static void write(SocketChannel channel, JsonObject message) throws IOException {
        // Written directly, as a stream over the channel would block while another thread reads.
        ByteBuffer line = ByteBuffer.wrap((message + "\n").getBytes(StandardCharsets.UTF_8));
        while (line.hasRemaining()) {
            channel.write(line);
        }
    }

    private static Thread daemonThread(String name, Runnable task) {
        Thread thread = new Thread(task, name);
        thread.setDaemon(true);
        return thread;
    }
}
