package allyouneed.raft.log;

import java.util.Arrays;
import java.util.Objects;

public class LogEntry {
    public enum Type {
        NORMAL,
        MEMBERSHIP
    }

    private long index;
    private long term;
    private Type type;
    private byte[] data;

    public LogEntry() {
    }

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

    public void setTerm(long term) {
        this.term = term;
    }

    public Type getType() {
        return type;
    }

    public void setType(Type type) {
        this.type = type;
    }

    public byte[] getData() {
        return Arrays.copyOf(data, data.length);
    }

    public void setData(byte[] data) {
        this.data = data == null ? new byte[0] : Arrays.copyOf(data, data.length);
    }

    public void setIndex(long index) {
        this.index = index;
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
