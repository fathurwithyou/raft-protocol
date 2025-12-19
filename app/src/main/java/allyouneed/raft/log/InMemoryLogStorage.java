package allyouneed.raft.log;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

public class InMemoryLogStorage implements LogStorage {
    // Indexing is 1-based for Raft, so we keep an unused placeholder at 0.
    private final List<LogEntry> entries = new ArrayList<>(Collections.singletonList(null));

    @Override
    public synchronized void append(LogEntry entry) {
        entries.add(entry);
    }

    @Override
    public synchronized Optional<LogEntry> get(long index) {
        if (index <= 0 || index >= entries.size()) {
            return Optional.empty();
        }
        return Optional.of(entries.get((int) index));
    }

    @Override
    public synchronized long lastIndex() {
        return entries.size() - 1L;
    }

    @Override
    public synchronized long lastTerm() {
        long last = lastIndex();
        if (last == 0) {
            return 0;
        }
        return entries.get((int) last).getTerm();
    }

    @Override
    public synchronized void truncateFrom(long index) {
        if (index <= 0) {
            entries.subList(1, entries.size()).clear();
            return;
        }
        if (index < entries.size()) {
            entries.subList((int) index, entries.size()).clear();
        }
    }

    @Override
    public synchronized List<LogEntry> sliceFrom(long startIndex) {
        if (startIndex <= 0) {
            startIndex = 1;
        }
        if (startIndex >= entries.size()) {
            return Collections.emptyList();
        }
        return new ArrayList<>(entries.subList((int) startIndex, entries.size()));
    }

    @Override
    public synchronized int size() {
        return entries.size() - 1;
    }
}
