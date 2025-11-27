package allyouneed.raft.rpc;

import allyouneed.common.NodeId;

import java.util.Objects;

public class MembershipChangeRequest {
    public enum Operation {
        ADD,
        REMOVE
    }

    private final long term;
    private final NodeId leaderId;
    private final Operation operation;
    private final NodeId target;

    public MembershipChangeRequest(long term, NodeId leaderId, Operation operation, NodeId target) {
        this.term = term;
        this.leaderId = Objects.requireNonNull(leaderId, "leaderId");
        this.operation = Objects.requireNonNull(operation, "operation");
        this.target = Objects.requireNonNull(target, "target");
    }

    public long getTerm() {
        return term;
    }

    public NodeId getLeaderId() {
        return leaderId;
    }

    public Operation getOperation() {
        return operation;
    }

    public NodeId getTarget() {
        return target;
    }
}
