
import textlab.Config;
import textlab.server.Server;
import textlab.storage.FileStore;
import textlab.storage.PostgresMetadata;

import java.net.InetSocketAddress;
import java.sql.DriverManager;
import java.util.UUID;

public class BenchmarkServer {
    public static void main(String[] args) throws Exception {
        var config = Config.environment();
        String schema = "bench_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = DriverManager.getConnection(config.db(), config.user(), config.password());
             var statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
        }
        try {
            String prefix = config.db().contains("?") ? "&" : "?";
            var scoped = new Config(config.db() + prefix + "currentSchema=" + schema, config.user(),
                    config.password(), config.storage(), config.bind(), 0, config.quota());
            run(scoped);
        } finally {
            try (var connection = DriverManager.getConnection(config.db(), config.user(), config.password());
                 var statement = connection.createStatement()) {
                statement.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    private static void run(Config config) throws Exception {
        try (var metadata = new PostgresMetadata(config);
             var store = new FileStore(config.storage(), metadata.logSlowCalls(), config.quota());
             var server = new Server(store, new InetSocketAddress(config.bind(), 0))) {
            Thread.ofVirtual().start(() -> {
                try {
                    System.in.read();
                } catch (java.io.IOException ignored) {
                } finally {
                    server.stop();
                }
            });
            System.out.println("PORT " + server.address().getPort());
            server.serve();
        }
    }
}
