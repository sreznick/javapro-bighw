package textlab;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import textlab.client.Client;
import textlab.protocol.Protocol;

import java.io.EOFException;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class ClientTest {
    @TempDir Path directory;

    @Test
    void rejectsTruncatedDownloadAndCleansTemporaryFile() throws Exception {
        checkFailedDownload(new byte[]{1, 2, 3}, new byte[]{1, 2}, EOFException.class);
    }

    @Test
    void rejectsEqualLengthDownloadWithWrongHash() throws Exception {
        checkFailedDownload(new byte[]{1, 2, 3}, new byte[]{1, 2, 4}, IOException.class);
    }

    private void checkFailedDownload(byte[] expected, byte[] actual, Class<? extends IOException> error)
            throws Exception {
        String id = UUID.randomUUID().toString();
        String hash = HexFormat.of().formatHex(Protocol.sha256().digest(expected));
        Path target = directory.resolve("received.bin");
        try (var listener = new ServerSocket(0)) {
            var pretendServer = new FutureTask<Void>(() -> {
                try (var socket = listener.accept()) {
                    byte[] command = ("DOWNLOAD " + id + "\n").getBytes(StandardCharsets.UTF_8);
                    assertArrayEquals(command, socket.getInputStream().readNBytes(command.length));
                    socket.getOutputStream().write(("FILE " + expected.length + " " + hash + "\n")
                            .getBytes(StandardCharsets.UTF_8));
                    socket.getOutputStream().write(actual);
                }
                return null;
            });
            Thread.ofVirtual().start(pretendServer);
            try (var client = new Client("127.0.0.1", listener.getLocalPort())) {
                assertThrows(error, () -> client.download(id, target));
            }
            pretendServer.get(5, TimeUnit.SECONDS);
        }
        try (var files = Files.list(directory)) {
            assertEquals(0, files.count());
        }
    }
}
