package allyouneed.raft.rpc;

import allyouneed.common.NodeId;

import java.util.Objects;

public class RequestVoteRequest {
    private long term;
    private NodeId candidateId;
    private long lastLogIndex;
    private long lastLogTerm;

    public RequestVoteRequest() {
    }

    public RequestVoteRequest(long term, NodeId candidateId, long lastLogIndex, long lastLogTerm) {
        this.term = term;
        this.candidateId = Objects.requireNonNull(candidateId, "candidateId");
        this.lastLogIndex = lastLogIndex;
        this.lastLogTerm = lastLogTerm;
    }

    public long getTerm() {
        return term;
    }

    public NodeId getCandidateId() {
        return candidateId;
    }

    public long getLastLogIndex() {
        return lastLogIndex;
    }

    public long getLastLogTerm() {
        return lastLogTerm;
    }
}
