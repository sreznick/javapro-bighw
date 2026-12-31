package textlab.storage;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

public interface Metadata {
    enum DeleteState { PENDING, DONE, FAILED }

    final class CommitUncertain extends SQLException {
        public CommitUncertain(SQLException cause) { super(cause); }
    }

    record Deletion(UUID id, UUID fileId, DeleteState state, String error) {}

    FileInfo find(UUID id);
    List<FileInfo> list(int offset, int limit);

    void publish(UUID id, String name, long size, String hash) throws SQLException;
    Deletion deletion(UUID id) throws SQLException;
    Deletion deletionFor(UUID fileId) throws SQLException;
    List<Deletion> pending(UUID after) throws SQLException;
    void schedule(UUID fileId, UUID requestId) throws SQLException;
    void finish(Deletion request, String error) throws SQLException;
}
