package activatorrail.bridge;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.JsonObject;
import java.io.BufferedReader;
import java.io.IOException;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class BridgeClientTest {
    private static final String HELLO = "{\"type\":\"hello\",\"version\":1,\"ready\":false,\"stopping\":false}";

    @TempDir
    Path directory;

    private final BlockingQueue<JsonObject> received = new LinkedBlockingQueue<>();
    private Path socket;
    private BridgeClient client;

    @BeforeEach
    void createClient() {
        socket = directory.resolve("bridge.sock");
        client = new BridgeClient(socket, () -> Messages.hello(false, false, null), received::add);
    }

    @AfterEach
    void closeClient() {
        client.close();
    }

    @Test
    void sendsHelloFirstOnEveryConnection() throws IOException {
        try (Driver driver = new Driver(socket)) {
            client.start();
            for (int i = 0; i < 2; i++) {
                try (Connection connection = driver.accept()) {
                    assertEquals(HELLO, connection.readLine());
                    client.send(Messages.join("Steve"));
                    assertEquals(Messages.join("Steve").toString(), connection.readLine());
                }
            }
        }
    }

    @Test
    void reconnectsAfterDriverRestart() throws IOException {
        client.start();
        for (int i = 0; i < 2; i++) {
            try (Driver driver = new Driver(socket); Connection connection = driver.accept()) {
                assertEquals(HELLO, connection.readLine());
            }
        }
    }

    @Test
    void dropsEventsWhileDisconnected() throws IOException {
        client.send(Messages.join("Early"));
        client.start();
        client.send(Messages.join("Unreachable"));
        try (Driver driver = new Driver(socket); Connection connection = driver.accept()) {
            assertEquals(HELLO, connection.readLine());
            client.send(Messages.join("Steve"));
            assertEquals(Messages.join("Steve").toString(), connection.readLine());
        }
    }

    @Test
    void eventsQueuedBeforeADisconnectAreNotReplayed() throws IOException {
        try (Driver driver = new Driver(socket)) {
            client.start();
            String large = "x".repeat(100_000);
            try (Connection connection = driver.accept()) {
                assertEquals(HELLO, connection.readLine());
                for (int i = 0; i < 100; i++) {
                    client.send(Messages.death(large));
                }
            }
            try (Connection connection = driver.accept()) {
                assertEquals(HELLO, connection.readLine());
                client.send(Messages.join("Steve"));
                assertEquals(Messages.join("Steve").toString(), connection.readLine());
            }
        }
    }

    @Test
    void sendNeverBlocksTheCaller() throws IOException {
        try (Driver driver = new Driver(socket)) {
            client.start();
            try (Connection connection = driver.accept()) {
                assertEquals(HELLO, connection.readLine());
                JsonObject message = Messages.death("x".repeat(100_000));
                assertTimeoutPreemptively(Duration.ofSeconds(2), () -> {
                    for (int i = 0; i < 100_000; i++) {
                        client.send(message);
                    }
                });
            }
        }
    }

    @Test
    void receivesMessagesWhileTheDriverStopsReading() throws Exception {
        try (Driver driver = new Driver(socket)) {
            client.start();
            try (Connection connection = driver.accept()) {
                assertEquals(HELLO, connection.readLine());
                JsonObject message = Messages.death("x".repeat(100_000));
                for (int i = 0; i < 100; i++) {
                    client.send(message);
                }
                connection.write("{\"type\":\"stop\"}\n");
                assertEquals("{\"type\":\"stop\"}", received().toString());
            }
        }
    }

    @Test
    void invalidMessagesAndFailingHandlersKeepTheConnection() throws Exception {
        client = new BridgeClient(socket, () -> Messages.hello(false, false, null), message -> {
            received.add(message);
            throw new IllegalArgumentException("unusable");
        });
        try (Driver driver = new Driver(socket)) {
            client.start();
            try (Connection connection = driver.accept()) {
                assertEquals(HELLO, connection.readLine());
                connection.write("nonsense\n[]\n{\"type\":\"stop\"}\n{\"type\":\"players\",\"id\":1}\n");
                assertEquals("{\"type\":\"stop\"}", received().toString());
                assertEquals("{\"type\":\"players\",\"id\":1}", received().toString());
            }
        }
    }

    @Test
    void closeEndsTheConnection() throws IOException {
        try (Driver driver = new Driver(socket)) {
            client.start();
            try (Connection connection = driver.accept()) {
                assertEquals(HELLO, connection.readLine());
                client.close();
                assertNull(connection.readLine());
            }
        }
    }

    @Test
    void closeDeliversWhatIsQueuedThenDoesNotReconnect() throws Exception {
        try (Driver driver = new Driver(socket)) {
            client.start();
            try (Connection connection = driver.accept()) {
                assertEquals(HELLO, connection.readLine());
                JsonObject large = Messages.death("x".repeat(100_000));
                for (int i = 0; i < 50; i++) {
                    client.send(large);
                }
                client.send(Messages.stopRequested());
                CompletableFuture<List<String>> lines = CompletableFuture.supplyAsync(connection::remainingLines);
                client.close();
                client.send(Messages.join("Late"));

                assertEquals(51, lines.get().size());
                assertEquals(Messages.stopRequested().toString(), lines.get().get(50));
            }
            assertFalse(driver.isContactedWithin(Duration.ofSeconds(3)));
        }
    }

    @Test
    void closeGivesUpOnADriverThatStopsReading() throws Exception {
        try (Driver driver = new Driver(socket)) {
            client.start();
            try (Connection connection = driver.accept()) {
                assertEquals(HELLO, connection.readLine());
                JsonObject large = Messages.death("x".repeat(100_000));
                for (int i = 0; i < 1000; i++) {
                    client.send(large);
                }
                assertTimeoutPreemptively(Duration.ofSeconds(2), client::close);
            }
            assertFalse(driver.isContactedWithin(Duration.ofSeconds(3)));
        }
    }

    @Test
    void threadsNeverKeepTheProcessAlive() throws IOException {
        try (Driver driver = new Driver(socket)) {
            client.start();
            try (Connection connection = driver.accept()) {
                assertEquals(HELLO, connection.readLine());
                client.send(Messages.ready());
                connection.readLine();
                assertTrue(Thread.getAllStackTraces().keySet().stream()
                    .filter(thread -> thread.getName().startsWith("Activator Rail"))
                    .allMatch(Thread::isDaemon));
            }
        }
    }

    private JsonObject received() throws InterruptedException {
        return received.poll(5, TimeUnit.SECONDS);
    }

    private static final class Driver implements AutoCloseable {
        private final Path socket;
        private final ServerSocketChannel listener;

        Driver(Path socket) throws IOException {
            this.socket = socket;
            listener = ServerSocketChannel.open(StandardProtocolFamily.UNIX);
            listener.bind(UnixDomainSocketAddress.of(socket));
        }

        Connection accept() throws IOException {
            return new Connection(listener.accept());
        }

        boolean isContactedWithin(Duration limit) throws IOException, InterruptedException {
            listener.configureBlocking(false);
            Thread.sleep(limit.toMillis());
            SocketChannel channel = listener.accept();
            if (channel == null) {
                return false;
            }
            channel.close();
            return true;
        }

        @Override
        public void close() throws IOException {
            listener.close();
            Files.delete(socket);
        }
    }

    private static final class Connection implements AutoCloseable {
        private final SocketChannel channel;
        private final BufferedReader reader;

        Connection(SocketChannel channel) {
            this.channel = channel;
            reader = new BufferedReader(Channels.newReader(channel, StandardCharsets.UTF_8));
        }

        String readLine() throws IOException {
            return reader.readLine();
        }

        List<String> remainingLines() {
            return reader.lines().toList();
        }

        void write(String text) throws IOException {
            channel.write(ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8)));
        }

        @Override
        public void close() throws IOException {
            channel.close();
        }
    }
}
