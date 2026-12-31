package textlab.server;
import textlab.protocol.Protocol;
import textlab.storage.FileInfo;
import textlab.storage.FileStore;
import textlab.storage.Metadata;

import java.io.IOException;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.lang.foreign.Arena;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousSocketChannel;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

final class Session {
    @Retention(RetentionPolicy.RUNTIME)
    @Target(ElementType.METHOD)
    private @interface Command {
        String value();
    }

    private static final System.Logger LOG = System.getLogger(Session.class.getName());
    private static final Map<String, MethodHandle> COMMANDS = registerCommands();
    private static final int MAP_WINDOW = 4 * 1024 * 1024;

    private final Wire wire;
    private final FileStore store;

    Session(AsynchronousSocketChannel socket, FileStore store) {
        this.wire = new Wire(socket);
        this.store = store;
    }

    void run() {
        try {
            for (String line; (line = wire.readLine()) != null; ) {
                int space = line.indexOf(' ');
                String command = space < 0 ? line : line.substring(0, space);
                String args = space < 0 ? "" : line.substring(space + 1);
                MethodHandle handler = COMMANDS.get(command);
                if (handler == null) {
                    wire.line("ERROR unknown_command");
                } else {
                    dispatch(handler, args);
                }
            }
        } catch (Wire.BadHeader e) {
            try {
                wire.line("ERROR invalid_header");
            } catch (IOException ignored) {
            }
        } catch (IOException e) {
            LOG.log(System.Logger.Level.DEBUG, "Connection closed", e);
        }
    }

    private void dispatch(MethodHandle handler, String args) throws IOException {
        try {
            handler.invokeExact(this, args);
        } catch (IllegalArgumentException e) {
            wire.line("ERROR invalid_arguments");
        } catch (FileStore.Rejected e) {
            wire.line("BUSY " + e.getMessage());
        } catch (SQLException | org.hibernate.HibernateException e) {
            LOG.log(System.Logger.Level.WARNING, "Metadata operation failed", e);
            wire.line("ERROR database");
        } catch (IOException | Error e) {
            throw e;
        } catch (Throwable e) {
            LOG.log(System.Logger.Level.ERROR, "Command failed", e);
            throw new IOException("Command failed", e);
        }
    }

    private static Map<String, MethodHandle> registerCommands() {
        var lookup = MethodHandles.lookup();
        var signature = MethodType.methodType(void.class, Session.class, String.class);
        Map<String, MethodHandle> handlers = new HashMap<>();
        for (var method : Session.class.getDeclaredMethods()) {
            var command = method.getAnnotation(Command.class);
            if (command == null) {
                continue;
            }
            try {
                var handle = lookup.unreflect(method);
                if (!handle.type().equals(signature) || handlers.putIfAbsent(command.value(), handle) != null) {
                    throw new IllegalStateException("Invalid command handler " + method);
                }
            } catch (IllegalAccessException e) {
                throw new ExceptionInInitializerError(e);
            }
        }
        return Map.copyOf(handlers);
    }

    @Command("UPLOAD")
    private void upload(String args) throws IOException, SQLException, FileStore.Rejected {
        int space = args.indexOf(' ');
        if (space < 1) {
            throw new IllegalArgumentException("Expected size and name");
        }
        long size = Long.parseLong(args, 0, space, 10);
        String name = args.substring(space + 1);
        FileStore.Upload upload;
        try {
            upload = store.upload(name, size);
        } catch (IOException e) {
            diskError(e);
            return;
        }

        FileStore.Published published;
        try (upload) {
            wire.line("READY");
            wire.receiveFile(size, upload);
            try {
                published = upload.publish();
            } catch (IOException e) {
                diskError(e);
                return;
            }
        }
        wire.line("OK id=" + published.id() + " sha256=" + published.hash());
    }

    @Command("DOWNLOAD")
    private void download(String args) throws IOException, FileStore.Rejected {
        FileStore.Download download;
        try {
            download = store.download(Protocol.id(args));
        } catch (IOException e) {
            diskError(e);
            return;
        }
        if (download == null) {
            wire.line("ERROR unavailable");
            return;
        }

        try (download) {
            FileInfo file = download.file();
            wire.line("FILE " + file.size() + " " + file.sha256());
            if (file.size() > 0) {
                sendFile(download.channel(), file.size());
            }
        } catch (SQLException e) {
            LOG.log(System.Logger.Level.WARNING, "Cannot finish queued deletion", e);
        }
    }

    private void sendFile(FileChannel channel, long size) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(Protocol.BUFFER_SIZE);
        for (long offset = 0; offset < size; ) {
            long length = Math.min(MAP_WINDOW, size - offset);
            try (Arena arena = Arena.ofConfined()) {
                ByteBuffer mapped = channel.map(FileChannel.MapMode.READ_ONLY, offset, length, arena).asByteBuffer();
                while (mapped.hasRemaining()) {
                    int count = Math.min(buffer.capacity(), mapped.remaining());
                    buffer.clear();
                    buffer.put(mapped.slice(mapped.position(), count)).flip();
                    mapped.position(mapped.position() + count);
                    wire.write(buffer);
                }
            }
            offset += length;
        }
    }

    @Command("INFO")
    private void info(String args) throws IOException {
        FileInfo file = store.info(Protocol.id(args));
        wire.line(file == null ? "ERROR unavailable" : "OK " + describe(file));
    }

    @Command("LIST")
    private void list(String args) throws IOException {
        String[] parts = args.split(" ", -1);
        if (parts.length != 2) {
            throw new IllegalArgumentException("Expected offset and limit");
        }
        int offset = Integer.parseInt(parts[0]);
        int limit = Integer.parseInt(parts[1]);
        if (offset < 0 || limit < 1 || limit > 100) {
            throw new IllegalArgumentException("Invalid page");
        }
        var files = store.list(offset, limit);
        wire.line("OK count=" + files.size() + files.stream()
                .map(file -> " [" + describe(file) + "]").collect(Collectors.joining()));
    }

    @Command("DELETE")
    private void delete(String args) throws IOException, SQLException {
        var request = store.delete(Protocol.id(args));
        if (request == null || request.state() == Metadata.DeleteState.DONE) {
            wire.line("OK deleted=true");
        } else if (request.state() == Metadata.DeleteState.FAILED) {
            wire.line("ERROR delete_failed " + describe(request));
        } else {
            wire.line("OK " + describe(request));
        }
    }

    @Command("DELETE_STATUS")
    private void deleteStatus(String args) throws IOException, SQLException {
        var request = store.deletion(Protocol.id(args));
        wire.line(request == null ? "ERROR unknown_request" : "OK " + describe(request));
    }

    @Command("STATS")
    private void stats(String args) throws IOException {
        if (!args.isEmpty()) {
            throw new IllegalArgumentException("Unexpected arguments");
        }
        var stats = store.stats();
        wire.line("OK uploads=" + stats.uploads() + " downloads=" + stats.downloads()
                + " used=" + stats.used() + " quota=" + stats.quota());
    }

    private static String describe(FileInfo file) {
        return "id=" + file.id() + " size=" + file.size() + " sha256=" + file.sha256()
                + " uploaded=" + file.uploadedAt() + " state=" + file.state() + " name64=" + encode(file.name());
    }

    private static String describe(Metadata.Deletion request) {
        return "request=" + request.id() + " state=" + request.state()
                + (request.error() == null ? "" : " error64=" + encode(request.error()));
    }

    private static String encode(String text) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }

    private void diskError(IOException error) throws IOException {
        LOG.log(System.Logger.Level.WARNING, "Storage operation failed", error);
        wire.line("ERROR storage");
    }
}
