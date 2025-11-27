package allyouneed.raft;

import allyouneed.raft.log.InMemoryLogStorage;
import allyouneed.raft.log.LogEntry;
import allyouneed.raft.log.LogStorage;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LogStorageTest {

    @Test
    void appendAndTruncate() {
        LogStorage storage = new InMemoryLogStorage();
        storage.append(new LogEntry(1, 1, LogEntry.Type.NORMAL, "a".getBytes()));
        storage.append(new LogEntry(2, 1, LogEntry.Type.NORMAL, "b".getBytes()));
        storage.append(new LogEntry(3, 2, LogEntry.Type.NORMAL, "c".getBytes()));

        assertEquals(3, storage.lastIndex());
        assertEquals(2, storage.lastTerm());
        assertTrue(storage.get(2).isPresent());
        assertEquals("b", new String(storage.get(2).get().getData()));

        storage.truncateFrom(2);
        assertEquals(1, storage.lastIndex());
        assertEquals(1, storage.lastTerm());
        assertFalse(storage.get(2).isPresent());

        storage.append(new LogEntry(2, 3, LogEntry.Type.NORMAL, "d".getBytes()));
        assertEquals(2, storage.lastIndex());
        assertEquals(3, storage.lastTerm());
    }
}
