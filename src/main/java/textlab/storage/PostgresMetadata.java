package textlab.storage;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.hibernate.SessionFactory;
import org.hibernate.cfg.Configuration;
import textlab.Config;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

public final class PostgresMetadata implements Metadata, AutoCloseable {
    private static final System.Logger LOG = System.getLogger(PostgresMetadata.class.getName());
    private final HikariDataSource pool;
    private final SessionFactory sessions;

    public PostgresMetadata(Config config) throws SQLException {
        var settings = new HikariConfig();
        settings.setJdbcUrl(config.db());
        settings.setUsername(config.user());
        settings.setPassword(config.password());
        settings.setMaximumPoolSize(8);
        settings.setMinimumIdle(1);
        settings.setConnectionTimeout(5_000);
        settings.addDataSourceProperty("connectTimeout", "5");
        settings.addDataSourceProperty("socketTimeout", "10");
        pool = new HikariDataSource(settings);
        try {
            transaction(connection -> {
                update(connection, """
                        CREATE TABLE IF NOT EXISTS stored_files (
                            id uuid PRIMARY KEY,
                            name varchar(255) NOT NULL,
                            size_bytes bigint NOT NULL CHECK (size_bytes >= 0),
                            sha256 varchar(64) NOT NULL,
                            uploaded_at timestamptz NOT NULL DEFAULT current_timestamp,
                            state varchar(12) NOT NULL CHECK (state IN ('AVAILABLE', 'DELETING', 'DELETED'))
                        )
                        """);
                update(connection, """
                        CREATE TABLE IF NOT EXISTS delete_requests (
                            id uuid PRIMARY KEY,
                            file_id uuid NOT NULL UNIQUE REFERENCES stored_files(id),
                            state varchar(12) NOT NULL CHECK (state IN ('PENDING', 'DONE', 'FAILED')),
                            error text
                        )
                        """);
                update(connection, """
                        CREATE INDEX IF NOT EXISTS stored_files_page
                        ON stored_files (uploaded_at DESC, id) WHERE state <> 'DELETED'
                        """);
            });
            sessions = createSessionFactory();
        } catch (SQLException | RuntimeException e) {
            pool.close();
            throw e;
        }
    }

    private SessionFactory createSessionFactory() {
        var configuration = new Configuration().addAnnotatedClass(FileInfo.class);
        configuration.getProperties().put("hibernate.connection.datasource", pool);
        configuration.setProperty("hibernate.hbm2ddl.auto", "validate");
        return configuration.buildSessionFactory();
    }

    public Metadata logSlowCalls() {
        return Metadata.class.cast(Proxy.newProxyInstance(Metadata.class.getClassLoader(),
                new Class<?>[]{Metadata.class}, (proxy, method, args) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        return switch (method.getName()) {
                            case "equals" -> proxy == args[0];
                            case "hashCode" -> System.identityHashCode(proxy);
                            case "toString" -> "Metadata[" + getClass().getSimpleName() + "]";
                            default -> throw new IllegalStateException(method.toString());
                        };
                    }
                    long start = System.nanoTime();
                    try {
                        return method.invoke(this, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    } finally {
                        long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                        if (millis >= 250) {
                            LOG.log(System.Logger.Level.WARNING, "Metadata {0} took {1} ms", method.getName(), millis);
                        }
                    }
                }));
    }

    @Override
    public FileInfo find(UUID id) {
        try (var session = sessions.openSession()) {
            return session.find(FileInfo.class, id);
        }
    }

    @Override
    public List<FileInfo> list(int offset, int limit) {
        try (var session = sessions.openSession()) {
            return session.createSelectionQuery("""
                            from FileInfo f where f.state <> :deleted order by f.uploadedAt desc, f.id
                            """, FileInfo.class)
                    .setParameter("deleted", FileInfo.State.DELETED)
                    .setFirstResult(offset)
                    .setMaxResults(limit)
                    .getResultList();
        }
    }

    @Override
    public void publish(UUID id, String name, long size, String hash) throws SQLException {
        transaction(connection -> update(connection, """
                INSERT INTO stored_files (id, name, size_bytes, sha256, state)
                VALUES (?, ?, ?, ?, 'AVAILABLE')
                """, id, name, size, hash));
    }

    @Override
    public Deletion deletion(UUID id) throws SQLException {
        return requests("SELECT id, file_id, state, error FROM delete_requests WHERE id = ?", id)
                .stream().findFirst().orElse(null);
    }

    @Override
    public Deletion deletionFor(UUID fileId) throws SQLException {
        return requests("SELECT id, file_id, state, error FROM delete_requests WHERE file_id = ?", fileId)
                .stream().findFirst().orElse(null);
    }

    @Override
    public List<Deletion> pending(UUID after) throws SQLException {
        String sql = "SELECT id, file_id, state, error FROM delete_requests WHERE state = 'PENDING'";
        if (after == null) {
            return requests(sql + " ORDER BY id LIMIT 100");
        }
        return requests(sql + " AND id > ? ORDER BY id LIMIT 100", after);
    }

    @Override
    public void schedule(UUID fileId, UUID requestId) throws SQLException {
        transaction(connection -> {
            update(connection, "UPDATE stored_files SET state = 'DELETING' WHERE id = ?", fileId);
            update(connection, """
                    INSERT INTO delete_requests (id, file_id, state) VALUES (?, ?, 'PENDING')
                    ON CONFLICT (file_id) DO UPDATE SET state = 'PENDING', error = NULL
                    """, requestId, fileId);
        });
    }

    @Override
    public void finish(Deletion request, String error) throws SQLException {
        transaction(connection -> {
            if (error == null) {
                update(connection, "UPDATE stored_files SET state = 'DELETED' WHERE id = ?", request.fileId());
            }
            update(connection, "UPDATE delete_requests SET state = ?, error = ? WHERE id = ?",
                    error == null ? "DONE" : "FAILED", error, request.id());
        });
    }

    private List<Deletion> requests(String sql, Object... parameters) throws SQLException {
        try (var connection = pool.getConnection(); var statement = connection.prepareStatement(sql)) {
            for (int i = 0; i < parameters.length; i++) {
                statement.setObject(i + 1, parameters[i]);
            }
            try (ResultSet rows = statement.executeQuery()) {
                List<Deletion> requests = new ArrayList<>();
                while (rows.next()) {
                    requests.add(new Deletion(rows.getObject(1, UUID.class), rows.getObject(2, UUID.class),
                            DeleteState.valueOf(rows.getString(3)), rows.getString(4)));
                }
                return requests;
            }
        }
    }

    private void transaction(SqlWork work) throws SQLException {
        boolean committing = false;
        try (var connection = pool.getConnection()) {
            connection.setAutoCommit(false);
            try {
                work.run(connection);
                committing = true;
                connection.commit();
            } catch (SQLException | RuntimeException e) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackError) {
                    e.addSuppressed(rollbackError);
                }
                throw e;
            }
        } catch (SQLException e) {
            if (committing) {
                throw new CommitUncertain(e);
            }
            throw e;
        }
    }

    private static void update(Connection connection, String sql, Object... parameters) throws SQLException {
        try (var statement = connection.prepareStatement(sql)) {
            for (int i = 0; i < parameters.length; i++) {
                statement.setObject(i + 1, parameters[i]);
            }
            statement.executeUpdate();
        }
    }

    @FunctionalInterface
    private interface SqlWork {
        void run(Connection connection) throws SQLException;
    }

    @Override
    public void close() {
        try {
            sessions.close();
        } finally {
            pool.close();
        }
    }
}
