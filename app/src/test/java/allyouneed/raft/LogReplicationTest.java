package allyouneed.raft;

import allyouneed.raft.log.InMemoryLogStorage;
import allyouneed.raft.log.LogEntry;
import allyouneed.raft.log.LogStorage;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class LogReplicationTest {

    @Test
    void testAppendAndRetrieve() {
        LogStorage storage = new InMemoryLogStorage();
        assertEquals(0, storage.lastIndex());
        assertEquals(0, storage.lastTerm());

        LogEntry entry1 = new LogEntry(1, 1, LogEntry.Type.NORMAL, "A".getBytes());
        storage.append(entry1);

        assertEquals(1, storage.lastIndex());
        assertEquals(1, storage.lastTerm());
        
        Optional<LogEntry> retrieved = storage.get(1);
        assertTrue(retrieved.isPresent());
        assertEquals(1, retrieved.get().getIndex());
        assertArrayEquals("A".getBytes(), retrieved.get().getData());
    }

    @Test
    void testLogTruncationOnConflict() {
        LogStorage storage = new InMemoryLogStorage();
        storage.append(new LogEntry(1, 1, LogEntry.Type.NORMAL, "A".getBytes()));
        storage.append(new LogEntry(2, 1, LogEntry.Type.NORMAL, "B".getBytes()));
        storage.append(new LogEntry(3, 1, LogEntry.Type.NORMAL, "C".getBytes()));

        assertEquals(3, storage.lastIndex());

        storage.truncateFrom(2);

        assertEquals(1, storage.lastIndex(), "Log should be truncated to index 1");
        
        assertTrue(storage.get(2).isEmpty());
        assertTrue(storage.get(3).isEmpty());
        
        storage.append(new LogEntry(2, 2, LogEntry.Type.NORMAL, "NewB".getBytes()));
        
        assertEquals(2, storage.lastIndex());
        assertEquals(2, storage.lastTerm());
        assertArrayEquals("NewB".getBytes(), storage.get(2).get().getData());
    }

    @Test
    void testSliceFrom() {
        LogStorage storage = new InMemoryLogStorage();
        for (int i = 1; i <= 5; i++) {
            storage.append(new LogEntry(i, 1, LogEntry.Type.NORMAL, ("Val" + i).getBytes()));
        }

        List<LogEntry> slice = storage.sliceFrom(3);
        
        assertEquals(3, slice.size());
        assertEquals(3, slice.get(0).getIndex());
        assertEquals(5, slice.get(2).getIndex());
    }
}