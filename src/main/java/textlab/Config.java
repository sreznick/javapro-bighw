package textlab;
import java.nio.file.Path;
import java.util.Map;

public record Config(String db, String user, String password, Path storage, String bind, int port, long quota) {
    public static Config environment() {
        Map<String, String> env = System.getenv();
        String password = env.get("TEXTLAB_DB_PASSWORD");
        if (password == null || password.isEmpty()) {
            throw new IllegalArgumentException("Set TEXTLAB_DB_PASSWORD");
        }
        return new Config(
                env.getOrDefault("TEXTLAB_DB", "jdbc:postgresql://127.0.0.1:55432/textlab"),
                env.getOrDefault("TEXTLAB_DB_USER", "textlab"),
                password,
                Path.of(env.getOrDefault("TEXTLAB_STORAGE", "data/files")),
                env.getOrDefault("TEXTLAB_BIND", "127.0.0.1"),
                Integer.parseInt(env.getOrDefault("TEXTLAB_PORT", "7070")),
                Long.parseLong(env.getOrDefault("TEXTLAB_QUOTA_BYTES", "8589934592")));
    }
}
