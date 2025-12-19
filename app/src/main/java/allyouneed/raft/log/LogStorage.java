package allyouneed.raft.log;

import java.util.List;
import java.util.Optional;

public interface LogStorage {
    /**
        Append a single entry at the end of the log.
     */
    void append(LogEntry entry);

    /**
        Get entry by absolute index (1-based). Returns empty if out of range.
     */
    Optional<LogEntry> get(long index);

    /**
        @return last log index, or 0 when log is empty.
     */
    long lastIndex();

    /**
        @return term of last entry, or 0 when log is empty.
     */
    long lastTerm();

    /**
        Remove entries from index (inclusive) to the end.
     */
    void truncateFrom(long index);

    /**
        Returns a snapshot of entries starting at the given index (inclusive).
     */
    List<LogEntry> sliceFrom(long startIndex);

    /**
        @return number of entries.
     */
    int size();
}
