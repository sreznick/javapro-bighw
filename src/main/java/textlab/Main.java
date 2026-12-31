package textlab;
import textlab.client.Client;
import textlab.server.Server;
import textlab.storage.FileStore;
import textlab.storage.PostgresMetadata;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;

public final class Main {
    private Main() {}

    public static void main(String[] args) throws Exception {
        if (args.length == 0 || Arrays.equals(args, new String[]{"server"})) {
            server();
        } else if (args[0].equals("client") && args.length >= 4) {
            client(args);
        } else {
            throw new IllegalArgumentException("""
                    Usage: server | client HOST PORT upload PATH | client HOST PORT download ID PATH
                           client HOST PORT info ID | list OFFSET LIMIT | delete ID | delete_status REQUEST | stats
                    """);
        }
    }

    private static void server() throws Exception {
        var config = Config.environment();
        var stopped = new CountDownLatch(1);
        Thread hook = null;
        try (var metadata = new PostgresMetadata(config);
             var store = new FileStore(config.storage(), metadata.logSlowCalls(), config.quota());
             var server = new Server(store, new InetSocketAddress(config.bind(), config.port()))) {
            hook = new Thread(() -> {
                server.stop();
                try {
                    stopped.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "textlab-shutdown");
            Runtime.getRuntime().addShutdownHook(hook);
            System.out.println("Listening on " + server.address());
            server.serve();
        } finally {
            stopped.countDown();
            if (hook != null) {
                try {
                    Runtime.getRuntime().removeShutdownHook(hook);
                } catch (IllegalStateException ignored) {
                    // The hook can already be running during VM shutdown.
                }
            }
        }
    }

    private static void client(String[] args) throws Exception {
        String command = args[3].toUpperCase(Locale.ROOT);
        int expected = switch (command) {
            case "STATS" -> 4;
            case "UPLOAD", "INFO", "DELETE", "DELETE_STATUS" -> 5;
            case "DOWNLOAD", "LIST" -> 6;
            default -> throw new IllegalArgumentException("Unknown command " + args[3]);
        };
        if (args.length != expected) {
            throw new IllegalArgumentException("Wrong number of arguments for " + args[3]);
        }
        try (var client = new Client(args[1], Integer.parseInt(args[2]))) {
            String result = switch (command) {
                case "UPLOAD" -> client.upload(Path.of(args[4]));
                case "DOWNLOAD" -> client.download(args[4], Path.of(args[5]));
                default -> {
                    String suffix = String.join(" ", Arrays.copyOfRange(args, 4, args.length));
                    yield client.command(suffix.isEmpty() ? command : command + " " + suffix);
                }
            };
            System.out.println(result);
        }
    }
}
