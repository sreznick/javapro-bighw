package textlab;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import textlab.storage.FileStore;
import textlab.storage.Metadata;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class FileStoreTest {
    @TempDir Path directory;

    @Test
    void incompleteUploadIsNeverPublishedAndReleasesQuota() throws Exception {
        Metadata metadata = mock(Metadata.class);
        try (var store = new FileStore(directory, metadata, 4)) {
            try (var upload = store.upload("../name.bin", 4)) {
                upload.write(ByteBuffer.wrap(new byte[]{1, 2, 3}));
                assertThrows(IllegalStateException.class, upload::publish);
                assertThrows(FileStore.Rejected.class, () -> store.upload("other", 1));
                assertEquals(new FileStore.Stats(1, 0, 4, 4), store.stats());
            }
            assertEquals(new FileStore.Stats(0, 0, 0, 4), store.stats());
            verify(metadata, never()).publish(any(), anyString(), anyLong(), anyString());
            assertEmptyDirectory();
        }
    }

    @Test
    void rolledBackPublicationRemovesContentButAmbiguousCommitKeepsItForRecovery() throws Exception {
        Metadata metadata = mock(Metadata.class);
        doThrow(new SQLException("rolled back"))
                .doThrow(new Metadata.CommitUncertain(new SQLException("disconnected")))
                .when(metadata).publish(any(), eq("empty"), eq(0L), anyString());

        try (var store = new FileStore(directory, metadata, 4)) {
            try (var upload = store.upload("empty", 0)) {
                assertThrows(SQLException.class, upload::publish);
            }
            assertEmptyDirectory();
            try (var upload = store.upload("empty", 0)) {
                assertThrows(Metadata.CommitUncertain.class, upload::publish);
            }
            try (var paths = Files.list(directory)) {
                assertEquals(1, paths.count());
            }
        }
        try (var recovered = new FileStore(directory, metadata, 4)) {
            assertEmptyDirectory();
            assertEquals(0, recovered.stats().used());
        }
    }

    @Test
    void reservationRemainsVisibleWhileMetadataPublicationIsBlocked() throws Exception {
        Metadata metadata = mock(Metadata.class);
        var committing = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        doAnswer(call -> {
            committing.countDown();
            if (!resume.await(5, TimeUnit.SECONDS)) {
                throw new SQLException("Test commit timed out");
            }
            return null;
        }).when(metadata).publish(any(), anyString(), eq(4L), anyString());

        try (var store = new FileStore(directory, metadata, 4)) {
            var task = new FutureTask<FileStore.Published>(() -> {
                try (var upload = store.upload("first", 4)) {
                    upload.write(ByteBuffer.wrap(new byte[4]));
                    return upload.publish();
                }
            });
            Thread.ofVirtual().start(task);
            try {
                assertTrue(committing.await(5, TimeUnit.SECONDS));
                assertEquals(new FileStore.Stats(1, 0, 4, 4), store.stats());
                assertThrows(FileStore.Rejected.class, () -> store.upload("second", 1));
                assertFalse(task.isDone());
            } finally {
                resume.countDown();
            }
            assertNotNull(task.get(5, TimeUnit.SECONDS).id());
            assertEquals(new FileStore.Stats(0, 0, 4, 4), store.stats());
        }
    }

    private void assertEmptyDirectory() throws Exception {
        try (var files = Files.list(directory)) {
            assertEquals(0, files.count());
        }
    }
}
