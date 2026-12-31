package textlab;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import textlab.client.Client;
import textlab.protocol.Protocol;
import textlab.server.Server;
import textlab.storage.FileStore;
import textlab.storage.PostgresMetadata;

import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.FutureTask;

import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = "TEXTLAB_TEST_DB", matches = ".+")
class PostgresIntegrationTest {
    @TempDir Path directory;
    private static final String HOST = "127.0.0.1";
    private static final long QUOTA = 16L * 1024 * 1024;
    private final String baseUrl = System.getenv("TEXTLAB_TEST_DB");
    private final String user = System.getenv().getOrDefault("TEXTLAB_DB_USER", "textlab");
    private final String password = System.getenv("TEXTLAB_DB_PASSWORD");
    private final String schema = "test_" + UUID.randomUUID().toString().replace("-", "");
    private Config config;
    private PostgresMetadata metadata;
    private FileStore store;
    private Server server;
    private FutureTask<Void> accept;
    private int port;

    @BeforeEach
    void start() throws Exception {
        try (var connection = DriverManager.getConnection(baseUrl, user, password);
             var statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
        }
        String jdbc = baseUrl + (baseUrl.contains("?") ? "&" : "?") + "currentSchema=" + schema;
        config = new Config(jdbc, user, password, directory.resolve("storage"), HOST, 0, QUOTA);
        startServer();
    }

    private void startServer() throws Exception {
        metadata = new PostgresMetadata(config);
        store = new FileStore(config.storage(), metadata.logSlowCalls(), config.quota());
        server = new Server(store, new InetSocketAddress(HOST, 0));
        port = server.address().getPort();
        accept = new FutureTask<>(() -> {
            server.serve();
            return null;
        });
        Thread.ofPlatform().start(accept);
    }

    private void stopServer() throws Exception {
        try {
            if (server != null) {
                try (Server closing = server) {
                    closing.stop();
                    accept.get();
                }
            }
        } finally {
            server = null;
            if (store != null) {
                store.close();
                store = null;
            }
            if (metadata != null) {
                metadata.close();
                metadata = null;
            }
        }
    }

    @AfterEach
    void stop() throws Exception {
        try {
            stopServer();
        } finally {
            try (var connection = DriverManager.getConnection(baseUrl, user, password);
                 var statement = connection.createStatement()) {
                statement.execute("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
            }
        }
    }

    @Test
    void fragmentedUtf8AndBinaryBodyWithPipelinedCommands() throws Exception {
        byte[] body = {0, 10, 13, (byte) 0xff, 7};
        try (var peer = new Peer()) {
            byte[] name = "UPLOAD 5 ../Ю ник.bin\n".getBytes(StandardCharsets.UTF_8);
            int split = "UPLOAD 5 ../".length() + 1;
            peer.socket.getOutputStream().write(name, 0, split);
            Thread.sleep(25);
            peer.socket.getOutputStream().write(name, split, name.length - split);
            assertEquals("READY", peer.line());
            peer.socket.getOutputStream().write(body, 0, 2);
            peer.socket.getOutputStream().write(body, 2, body.length - 2);
            peer.send("STATS\nLIST 0 1\nLIST 1 1\n");
            String id = field(peer.line(), "id");
            assertEquals("OK uploads=0 downloads=0 used=5 quota=" + QUOTA, peer.line());
            assertTrue(peer.line().contains("id=" + id));
            assertEquals("OK count=0", peer.line());

            peer.send("DOWNLOAD " + id + "\nINFO " + id + "\n");
            assertEquals("FILE 5 " + HexFormat.of().formatHex(Protocol.sha256().digest(body)), peer.line());
            assertArrayEquals(body, peer.socket.getInputStream().readNBytes(5));
            assertTrue(peer.line().contains("state=AVAILABLE"));
            peer.send("UPLOAD 0 empty file\n");
            assertEquals("READY", peer.line());
            String empty = field(peer.line(), "id");
            peer.send("DOWNLOAD " + empty + "\nSTATS\n");
            assertTrue(peer.line().startsWith("FILE 0 "));
            assertTrue(peer.line().startsWith("OK uploads=0"));
            peer.send("DELETE " + id + "\nDELETE " + id + "\nINFO " + id + "\n");
            assertEquals("OK deleted=true", peer.line());
            assertEquals("OK deleted=true", peer.line());
            assertTrue(peer.line().contains("state=DELETED"));
        }
    }

    @Test
    void rejectsMalformedInputAndBoundsHeadersInBytes() throws Exception {
        try (var peer = new Peer()) {
            peer.send("INFO 1-1-1-1-1\nLIST 0 101\nUPLOAD -1 invalid\nUPLOAD 0 unsafe\tname\n");
            for (int i = 0; i < 4; i++) {
                assertEquals("ERROR invalid_arguments", peer.line());
            }
            peer.send("Q".repeat(4096) + "\n");
            assertEquals("ERROR unknown_command", peer.line());
            peer.send("Ю".repeat(2049) + "\n");
            assertEquals("ERROR invalid_header", peer.line());
            assertEquals(-1, peer.socket.getInputStream().read());
        }
    }

    @Test
    void limitsUploadsAndReclaimsQuotaOnDisconnectAndIdleTimeout() throws Exception {
        List<Peer> uploading = new ArrayList<>();
        try (var control = new Peer()) {
            for (int i = 0; i < 4; i++) {
                var other = new Peer();
                uploading.add(other);
                other.send("UPLOAD 4194304 file-" + i + "\n");
                assertEquals("READY", other.line());
            }
            long idleSince = System.nanoTime();
            control.send("UPLOAD 0 extra\nLIST 0 10\nSTATS\n");
            assertEquals("BUSY upload_limit", control.line());
            assertEquals("OK count=0", control.line());
            assertTrue(control.line().contains("uploads=4 downloads=0 used=" + QUOTA));
            for (int i = 0; i < 3; i++) {
                uploading.get(i).close();
            }
            await(() -> store.stats().uploads() == 1, Duration.ofSeconds(4));
            control.send("UPLOAD 16777216 no-space\n");
            assertEquals("BUSY quota", control.line());
            var idle = uploading.get(3);
            idle.socket.setSoTimeout(13_000);
            try {
                assertEquals(-1, idle.socket.getInputStream().read());
            } catch (SocketException e) {
                // Closing an asynchronous read can reset the socket on Windows.
            }
            assertTrue(System.nanoTime() - idleSince >= Duration.ofSeconds(9).toNanos());
            await(() -> store.stats().used() == 0, Duration.ofSeconds(3));
        } finally {
            for (Peer peer : uploading) {
                peer.close();
            }
        }
    }

    @Test
    void restartKeepsPublishedFilesAndCompletesDeleteAfterMissingContents() throws Exception {
        String kept;
        String deleted;
        try (var peer = new Peer()) {
            kept = peer.upload(new byte[]{7, 0, 10});
            deleted = peer.upload(new byte[]{8});
        }
        stopServer();
        UUID request = UUID.randomUUID();
        try (var db = new PostgresMetadata(config)) {
            db.schedule(UUID.fromString(deleted), request);
        }
        Files.delete(config.storage().resolve(deleted + ".bin"));
        Path incomplete = Files.writeString(config.storage().resolve(UUID.randomUUID() + ".part"), "partial");
        Path orphan = Files.writeString(config.storage().resolve(UUID.randomUUID() + ".bin"), "orphan");
        startServer();
        try (var peer = new Peer()) {
            peer.send("DOWNLOAD " + kept + "\nDELETE_STATUS " + request + "\nSTATS\n");
            assertTrue(peer.line().startsWith("FILE 3 "));
            assertArrayEquals(new byte[]{7, 0, 10}, peer.socket.getInputStream().readNBytes(3));
            assertEquals("OK request=" + request + " state=DONE", peer.line());
            assertEquals("OK uploads=0 downloads=0 used=3 quota=" + QUOTA, peer.line());
            assertFalse(Files.exists(incomplete));
            assertFalse(Files.exists(orphan));
        }
    }

    @Test
    void retriesFailedDeleteWithTheSameRequestId() throws Exception {
        try (var peer = new Peer()) {
            String id = peer.upload(new byte[]{3});
            Path content = config.storage().resolve(id + ".bin");
            Path backup = Files.move(content, directory.resolve("backup"));
            Path blocker = Files.createDirectory(content).resolve("blocker");
            Files.writeString(blocker, "non-empty");
            peer.send("DELETE " + id + "\n");
            String failure = peer.line();
            assertTrue(failure.startsWith("ERROR delete_failed "));
            String request = field(failure, "request");
            peer.send("DELETE_STATUS " + request + "\n");
            assertTrue(peer.line().contains("state=FAILED"));
            Files.delete(blocker);
            Files.delete(content);
            Files.move(backup, content);
            peer.send("DELETE " + id + "\nDELETE_STATUS " + request + "\n");
            assertEquals("OK deleted=true", peer.line());
            assertEquals("OK request=" + request + " state=DONE", peer.line());
        }
    }

    @Test
    void realClientValidatesDownloadAndDoesNotOverwrite() throws Exception {
        Path input = Files.write(directory.resolve("source.bin"), sampleFile());
        Path target = directory.resolve("client.bin");
        try (var client = new Client(HOST, port)) {
            String id = field(client.upload(input), "id");
            client.download(id, target);
            assertEquals(-1, Files.mismatch(input, target));
            Files.writeString(target, "previous content");
            assertThrows(IOException.class, () -> client.download(id, target));
            assertEquals("previous content", Files.readString(target));
        }
    }

    private static byte[] sampleFile() {
        byte[] bytes = new byte[4 * 1024 * 1024 + 97];
        new Random(123).nextBytes(bytes);
        return bytes;
    }

    private static String field(String line, String key) {
        return java.util.Arrays.stream(line.split(" ")).filter(part -> part.startsWith(key + "=")).findFirst()
                .orElseThrow(() -> new AssertionError(line)).substring(key.length() + 1);
    }

    private static void await(java.util.function.BooleanSupplier check, Duration timeout) throws Exception {
        long end = System.nanoTime() + timeout.toNanos();
        while (!check.getAsBoolean() && System.nanoTime() < end) {
            Thread.sleep(25);
        }
        assertTrue(check.getAsBoolean());
    }

    private final class Peer implements AutoCloseable {
        private final Socket socket = new Socket();

        Peer() throws IOException {
            socket.connect(new InetSocketAddress(HOST, port), 3000);
            socket.setTcpNoDelay(true);
            socket.setSoTimeout(8000);
        }

        void send(String command) throws IOException {
            socket.getOutputStream().write(command.getBytes(StandardCharsets.UTF_8));
        }

        String upload(byte[] bytes) throws IOException {
            send("UPLOAD " + bytes.length + " data.bin\n");
            assertEquals("READY", line());
            socket.getOutputStream().write(bytes);
            return field(line(), "id");
        }

        String line() throws IOException {
            var bytes = new java.io.ByteArrayOutputStream();
            for (int next; (next = socket.getInputStream().read()) >= 0; ) {
                if (next == '\n') {
                    return bytes.toString(StandardCharsets.UTF_8);
                }
                bytes.write(next);
            }
            throw new EOFException("Incomplete response");
        }

        @Override public void close() throws IOException {
            socket.close();
        }
    }
}
