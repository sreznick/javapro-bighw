package textlab.protocol;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.UUID;

public final class Protocol {
    public static final int MAX_HEADER = 4096;
    public static final int BUFFER_SIZE = 64 * 1024;
    public static final int TIMEOUT_SECONDS = 10;
    public static final long MAX_FILE_SIZE = 1L << 30;

    private Protocol() {}

    public static String decode(byte[] bytes, int size) throws IOException {
        return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes, 0, size)).toString();
    }

    public static UUID id(String text) {
        UUID id = UUID.fromString(text);
        if (!id.toString().equalsIgnoreCase(text)) {
            throw new IllegalArgumentException("Invalid id");
        }
        return id;
    }

    public static void checkUpload(long size, String name) {
        if (size < 0 || size > MAX_FILE_SIZE) {
            throw new IllegalArgumentException("Invalid file size");
        }
        if (name.isEmpty() || name.length() > 255 || name.chars().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Invalid file name");
        }
    }

    public static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
    }
}
