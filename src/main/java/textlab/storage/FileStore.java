package textlab.storage;
import textlab.protocol.Protocol;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

public final class FileStore implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(FileStore.class.getName());
    private static final int MAX_UPLOADS = 4;
    private static final int MAX_DOWNLOADS = 8;
    private static final boolean WINDOWS = System.getProperty("os.name").startsWith("Windows");

    public record Published(UUID id, String hash) {}
    public record Stats(int uploads, int downloads, long used, long quota) {}

    public static final class Rejected extends Exception {
        public Rejected(String message) { super(message); }
    }

    private static final class Stripe {
        final Map<UUID, Integer> readers = new HashMap<>();
    }

    private final Stripe[] stripes = IntStream.range(0, 256).mapToObj(i -> new Stripe()).toArray(Stripe[]::new);
    private final Path directory;
    private final Metadata metadata;
    private final long quota;
    private final ScheduledExecutorService maintenance;
    private int uploads;
    private int downloads;
    private long used;

    public FileStore(Path directory, Metadata metadata, long quota) throws IOException, SQLException {
        if (quota < 0) {
            throw new IllegalArgumentException("Negative quota");
        }
        this.directory = directory.toAbsolutePath();
        this.metadata = metadata;
        this.quota = quota;
        Files.createDirectories(directory);
        recoverFiles();
        recoverDeletes();
        maintenance = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform()
                .name("textlab-delete-recovery").factory());
        maintenance.scheduleWithFixedDelay(this::retryPending, 2, 2, TimeUnit.SECONDS);
    }

    public synchronized Stats stats() {
        return new Stats(uploads, downloads, used, quota);
    }

    public FileInfo info(UUID id) {
        return metadata.find(id);
    }

    public List<FileInfo> list(int offset, int limit) {
        return metadata.list(offset, limit);
    }

    public Metadata.Deletion deletion(UUID id) throws SQLException {
        return metadata.deletion(id);
    }

    public Upload upload(String name, long size) throws IOException, Rejected {
        Protocol.checkUpload(size, name);
        synchronized (this) {
            if (uploads >= MAX_UPLOADS) {
                throw new Rejected("upload_limit");
            }
            if (used > quota || size > quota - used) {
                throw new Rejected("quota");
            }
            uploads++;
            used += size;
        }
        UUID id = UUID.randomUUID();
        try {
            return new Upload(id, name, size, FileChannel.open(temporary(id), CREATE_NEW, WRITE));
        } catch (IOException | RuntimeException e) {
            releaseUpload(size, false);
            throw e;
        }
    }

    public Download download(UUID id) throws IOException, Rejected {
        Stripe stripe = stripe(id);
        synchronized (stripe) {
            FileInfo file = metadata.find(id);
            if (file == null || file.state() != FileInfo.State.AVAILABLE) {
                return null;
            }
            synchronized (this) {
                if (downloads >= MAX_DOWNLOADS) {
                    throw new Rejected("download_limit");
                }
                downloads++;
            }
            try {
                FileChannel channel = FileChannel.open(content(id), READ);
                stripe.readers.merge(id, 1, Integer::sum);
                return new Download(file, channel);
            } catch (IOException | RuntimeException e) {
                releaseDownload();
                throw e;
            }
        }
    }

    public Metadata.Deletion delete(UUID id) throws SQLException {
        Stripe stripe = stripe(id);
        synchronized (stripe) {
            FileInfo file = metadata.find(id);
            if (file == null || file.state() == FileInfo.State.DELETED) {
                return null;
            }
            Metadata.Deletion request = metadata.deletionFor(id);
            if (request == null || request.state() == Metadata.DeleteState.FAILED) {
                UUID requestId = request == null ? UUID.randomUUID() : request.id();
                metadata.schedule(id, requestId);
                request = new Metadata.Deletion(requestId, id, Metadata.DeleteState.PENDING, null);
            }
            return stripe.readers.containsKey(id) ? request : finishDelete(request, file.size());
        }
    }

    private Metadata.Deletion finishDelete(Metadata.Deletion request, long size) throws SQLException {
        String error = null;
        try {
            if (Files.deleteIfExists(content(request.fileId()))) {
                releaseBytes(size);
            }
            syncDirectory();
        } catch (IOException e) {
            error = e.toString();
            LOG.log(System.Logger.Level.WARNING, "Cannot delete " + request.fileId(), e);
        }
        metadata.finish(request, error);
        return new Metadata.Deletion(request.id(), request.fileId(),
                error == null ? Metadata.DeleteState.DONE : Metadata.DeleteState.FAILED, error);
    }

    private void recoverFiles() throws IOException {
        try (var files = Files.newDirectoryStream(directory)) {
            for (Path path : files) {
                String name = path.getFileName().toString();
                if (name.endsWith(".part")) {
                    Files.delete(path);
                } else if (name.endsWith(".bin")) {
                    FileInfo info = findStored(name.substring(0, name.length() - 4));
                    if (info == null || info.state() == FileInfo.State.DELETED) {
                        Files.delete(path);
                    } else {
                        used = Math.addExact(used, info.size());
                    }
                }
            }
        }
    }

    private FileInfo findStored(String filename) {
        UUID id;
        try {
            id = Protocol.id(filename);
        } catch (IllegalArgumentException e) {
            return null;
        }
        return metadata.find(id);
    }

    private void recoverDeletes() throws SQLException {
        UUID after = null;
        while (true) {
            List<Metadata.Deletion> batch = metadata.pending(after);
            if (batch.isEmpty()) {
                return;
            }
            for (var candidate : batch) {
                after = candidate.id();
                UUID id = candidate.fileId();
                Stripe stripe = stripe(id);
                synchronized (stripe) {
                    if (!stripe.readers.containsKey(id)) {
                        var current = metadata.deletion(after);
                        if (current != null && current.state() == Metadata.DeleteState.PENDING) {
                            finishDelete(current, metadata.find(id).size());
                        }
                    }
                }
            }
        }
    }

    private void retryPending() {
        try {
            recoverDeletes();
        } catch (SQLException | RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "Cannot resume deletions", e);
        }
    }

    private Stripe stripe(UUID id) {
        return stripes[id.hashCode() & (stripes.length - 1)];
    }

    private Path temporary(UUID id) {
        return directory.resolve(id + ".part");
    }

    private Path content(UUID id) {
        return directory.resolve(id + ".bin");
    }

    private void syncDirectory() throws IOException {
        if (!WINDOWS) {
            try (var channel = FileChannel.open(directory, READ)) {
                channel.force(true);
            }
        }
    }

    private synchronized void releaseUpload(long size, boolean keepBytes) {
        uploads--;
        if (!keepBytes) {
            used -= size;
        }
    }

    private synchronized void releaseDownload() {
        downloads--;
    }

    private synchronized void releaseBytes(long size) {
        used -= size;
    }

    @Override
    public void close() {
        maintenance.close();
    }

    public final class Upload implements AutoCloseable {
        private final UUID id;
        private final String name;
        private final long size;
        private final FileChannel channel;
        private final MessageDigest digest = Protocol.sha256();
        private long written;
        private boolean moved;
        private boolean keepBytes;
        private boolean closed;

        private Upload(UUID id, String name, long size, FileChannel channel) {
            this.id = id;
            this.name = name;
            this.size = size;
            this.channel = channel;
        }

        public void write(ByteBuffer data) throws IOException {
            if (closed || moved || data.remaining() > size - written) {
                throw new IllegalStateException("Invalid upload data");
            }
            digest.update(data.duplicate());
            while (data.hasRemaining()) {
                written += channel.write(data);
            }
        }

        public Published publish() throws IOException, SQLException {
            if (closed || moved || written != size) {
                throw new IllegalStateException("Incomplete upload");
            }
            String hash = HexFormat.of().formatHex(digest.digest());
            channel.force(true);
            channel.close();
            Files.move(temporary(id), content(id), ATOMIC_MOVE);
            moved = true;
            syncDirectory();
            try {
                metadata.publish(id, name, size, hash);
                keepBytes = true;
                return new Published(id, hash);
            } catch (Metadata.CommitUncertain e) {
                keepBytes = true;
                throw e;
            }
        }

        @Override
        public void close() throws IOException {
            if (closed) {
                return;
            }
            closed = true;
            try {
                channel.close();
            } finally {
                try {
                    if (!keepBytes) {
                        Files.deleteIfExists(moved ? content(id) : temporary(id));
                    }
                } finally {
                    releaseUpload(size, keepBytes);
                }
            }
        }
    }

    public final class Download implements AutoCloseable {
        private final FileInfo file;
        private final FileChannel channel;
        private boolean closed;

        private Download(FileInfo file, FileChannel channel) {
            this.file = file;
            this.channel = channel;
        }

        public FileInfo file() { return file; }
        public FileChannel channel() { return channel; }

        @Override
        public void close() throws IOException, SQLException {
            if (closed) {
                return;
            }
            closed = true;
            UUID id = file.id();
            Stripe stripe = stripe(id);
            try {
                channel.close();
            } finally {
                synchronized (stripe) {
                    int remaining = stripe.readers.get(id) - 1;
                    releaseDownload();
                    if (remaining == 0) {
                        stripe.readers.remove(id);
                        var request = metadata.deletionFor(id);
                        if (request != null && request.state() == Metadata.DeleteState.PENDING) {
                            finishDelete(request, file.size());
                        }
                    } else {
                        stripe.readers.put(id, remaining);
                    }
                }
            }
        }
    }
}
