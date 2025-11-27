package allyouneed.raft.log;

import java.util.Arrays;
import java.util.Objects;

public class LogEntry {
    public enum Type {
        NORMAL,
        MEMBERSHIP
    }

    private final long index;
    private final long term;
    private final Type type;
    private final byte[] data;

    public LogEntry(long index, long term, Type type, byte[] data) {
        this.index = index;
        this.term = term;
        this.type = Objects.requireNonNull(type, "type");
        this.data = data == null ? new byte[0] : Arrays.copyOf(data, data.length);
    }

    public long getIndex() {
        return index;
    }

    public long getTerm() {
        return term;
    }

    public Type getType() {
        return type;
    }

    public byte[] getData() {
        return Arrays.copyOf(data, data.length);
    }

    @Override
    public String toString() {
        return "LogEntry{" +
                "index=" + index +
                ", term=" + term +
                ", type=" + type +
                ", dataLength=" + data.length +
                '}';
    }
}
