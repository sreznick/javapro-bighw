package textlab.client;
import textlab.protocol.Protocol;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.HexFormat;

public final class Client implements AutoCloseable {
    private static final int TIMEOUT_MILLIS = Protocol.TIMEOUT_SECONDS * 1000;
    private static final int MAX_RESPONSE = 512 * 1024;
    private final Socket socket;
    private final InputStream input;
    private final OutputStream output;

    public Client(String host, int port) throws IOException {
        socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(host, port), TIMEOUT_MILLIS);
            socket.setSoTimeout(TIMEOUT_MILLIS);
            socket.setTcpNoDelay(true);
            input = new BufferedInputStream(socket.getInputStream(), Protocol.BUFFER_SIZE);
            output = new BufferedOutputStream(socket.getOutputStream(), Protocol.BUFFER_SIZE);
        } catch (IOException | RuntimeException e) {
            socket.close();
            throw e;
        }
    }

    public String upload(Path path) throws IOException {
        long size = Files.size(path);
        String name = path.getFileName().toString();
        Protocol.checkUpload(size, name);
        try (var file = Files.newInputStream(path)) {
            send("UPLOAD " + size + " " + name);
            String response = readLine();
            if (!response.equals("READY")) {
                throw new IOException(response);
            }
            try {
                transfer(file, output, size, null);
                output.flush();
            } catch (IOException e) {
                socket.close();
                throw e;
            }
            return requireOk(readLine());
        }
    }

    public String download(String id, Path target) throws IOException {
        Protocol.id(id);
        Path absolute = target.toAbsolutePath().normalize();
        if (Files.exists(absolute, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new FileAlreadyExistsException(target.toString());
        }
        Path temporary = Files.createTempFile(absolute.getParent(), ".textlab-", ".part");
        try {
            send("DOWNLOAD " + id);
            String response = readLine();
            if (!response.startsWith("FILE ")) {
                throw new IOException(response);
            }
            long size;
            String hash;
            try {
                String[] fields = response.split(" ", -1);
                if (fields.length != 3 || !fields[2].matches("[0-9a-f]{64}")) {
                    throw new IllegalArgumentException("Invalid FILE header");
                }
                size = Long.parseLong(fields[1]);
                if (size < 0 || size > Protocol.MAX_FILE_SIZE) {
                    throw new IllegalArgumentException("Invalid FILE size");
                }
                hash = fields[2];
            } catch (IllegalArgumentException e) {
                socket.close();
                throw new IOException(e.getMessage(), e);
            }
            var digest = Protocol.sha256();
            try (var file = Files.newOutputStream(temporary)) {
                transfer(input, file, size, digest);
            } catch (IOException e) {
                socket.close();
                throw e;
            }
            if (!hash.equals(HexFormat.of().formatHex(digest.digest()))) {
                throw new IOException("SHA-256 mismatch");
            }
            publishLocal(temporary, absolute);
            return "OK bytes=" + size + " sha256=" + hash;
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private static void publishLocal(Path temporary, Path target) throws IOException {
        try {
            Files.createLink(target, temporary);
            return;
        } catch (FileAlreadyExistsException e) {
            throw e;
        } catch (UnsupportedOperationException | FileSystemException e) {
        }

        boolean created = false;
        try (var source = Files.newInputStream(temporary);
             var destination = Files.newOutputStream(target, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            created = true;
            source.transferTo(destination);
        } catch (IOException e) {
            if (created) {
                try {
                    Files.deleteIfExists(target);
                } catch (IOException cleanup) {
                    e.addSuppressed(cleanup);
                }
            }
            throw e;
        }
    }

    public String command(String line) throws IOException {
        send(line);
        return requireOk(readLine());
    }

    private void send(String line) throws IOException {
        byte[] bytes = line.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > Protocol.MAX_HEADER || line.indexOf('\n') >= 0) {
            throw new IllegalArgumentException("Invalid command header");
        }
        output.write(bytes);
        output.write('\n');
        output.flush();
    }

    private String readLine() throws IOException {
        var line = new ByteArrayOutputStream();
        for (int next; (next = input.read()) != -1; ) {
            if (next == '\n') {
                return Protocol.decode(line.toByteArray(), line.size());
            }
            if (line.size() == MAX_RESPONSE) {
                throw new IOException("Response too long");
            }
            line.write(next);
        }
        throw new EOFException("Incomplete server response");
    }

    private static String requireOk(String response) throws IOException {
        if (!response.equals("OK") && !response.startsWith("OK ")) {
            throw new IOException(response);
        }
        return response;
    }

    private static void transfer(InputStream source, OutputStream target, long size, MessageDigest digest)
            throws IOException {
        byte[] buffer = new byte[Protocol.BUFFER_SIZE];
        long left = size;
        while (left > 0) {
            int read = source.read(buffer, 0, (int) Math.min(left, buffer.length));
            if (read < 0) {
                throw new EOFException("Incomplete file");
            }
            target.write(buffer, 0, read);
            if (digest != null) {
                digest.update(buffer, 0, read);
            }
            left -= read;
        }
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
