package textlab.server;
import textlab.protocol.Protocol;
import textlab.storage.FileStore;

import java.io.EOFException;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousSocketChannel;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class Wire {
    static final class BadHeader extends IOException {}

    private final AsynchronousSocketChannel socket;
    private final ByteBuffer input = ByteBuffer.allocate(Protocol.BUFFER_SIZE);
    private final byte[] header = new byte[Protocol.MAX_HEADER];

    Wire(AsynchronousSocketChannel socket) {
        this.socket = socket;
        input.limit(0);
    }

    String readLine() throws IOException {
        int length = 0;
        while (fill()) {
            byte next = input.get();
            if (next == '\n') {
                try {
                    return Protocol.decode(header, length);
                } catch (CharacterCodingException e) {
                    throw new BadHeader();
                }
            }
            if (length == header.length) {
                throw new BadHeader();
            }
            header[length++] = next;
        }
        if (length != 0) {
            throw new EOFException("Incomplete header");
        }
        return null;
    }

    void receiveFile(long size, FileStore.Upload upload) throws IOException {
        long left = size;
        while (left > 0) {
            if (!fill()) {
                throw new EOFException("Incomplete upload");
            }
            int count = (int) Math.min(left, input.remaining());
            upload.write(input.slice(input.position(), count));
            input.position(input.position() + count);
            left -= count;
        }
    }

    private boolean fill() throws IOException {
        if (input.hasRemaining()) {
            return true;
        }
        input.clear();
        int count;
        do {
            count = await(socket.read(input));
        } while (count == 0);
        input.flip();
        return count >= 0;
    }

    void line(String line) throws IOException {
        write(ByteBuffer.wrap((line + "\n").getBytes(StandardCharsets.UTF_8)));
    }

    void write(ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            await(socket.write(buffer));
        }
    }

    private static int await(Future<Integer> result) throws IOException {
        try {
            return result.get(Protocol.TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            throw new SocketTimeoutException("Connection idle");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Connection interrupted", e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof IOException io) {
                throw io;
            }
            throw new IOException("Network operation failed", e.getCause());
        }
    }
}
