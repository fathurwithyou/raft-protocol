package allyouneed.raft.rpc;

import allyouneed.common.NodeId;
import allyouneed.raft.log.LogEntry;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

public class AppendEntriesRequest {
    private long term;
    private NodeId leaderId;
    private long prevLogIndex;
    private long prevLogTerm;
    private List<LogEntry> entries;
    private long leaderCommit;

    public AppendEntriesRequest() {
    }

    public AppendEntriesRequest(long term,
                                NodeId leaderId,
                                long prevLogIndex,
                                long prevLogTerm,
                                List<LogEntry> entries,
                                long leaderCommit) {
        this.term = term;
        this.leaderId = Objects.requireNonNull(leaderId, "leaderId");
        this.prevLogIndex = prevLogIndex;
        this.prevLogTerm = prevLogTerm;
        this.entries = entries == null ? Collections.emptyList() : new ArrayList<>(entries);
        this.leaderCommit = leaderCommit;
    }

    public long getTerm() {
        return term;
    }

    public NodeId getLeaderId() {
        return leaderId;
    }

    public long getPrevLogIndex() {
        return prevLogIndex;
    }

    public long getPrevLogTerm() {
        return prevLogTerm;
    }

    public List<LogEntry> getEntries() {
        return Collections.unmodifiableList(entries);
    }

    public long getLeaderCommit() {
        return leaderCommit;
    }
}
