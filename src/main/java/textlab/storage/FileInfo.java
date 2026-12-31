package textlab.storage;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "stored_files")
public class FileInfo {
    public enum State { AVAILABLE, DELETING, DELETED }

    @Id
    private UUID id;
    private String name;
    @Column(name = "size_bytes")
    private long size;
    private String sha256;
    @Column(name = "uploaded_at")
    private Instant uploadedAt;
    @Enumerated(EnumType.STRING)
    private State state;

    protected FileInfo() {}

    public UUID id() { return id; }
    public String name() { return name; }
    public long size() { return size; }
    public String sha256() { return sha256; }
    public Instant uploadedAt() { return uploadedAt; }
    public State state() { return state; }
}
