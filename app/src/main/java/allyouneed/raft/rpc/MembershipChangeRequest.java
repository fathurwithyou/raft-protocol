package allyouneed.raft.rpc;

import allyouneed.common.NodeId;

import java.util.Objects;

public class MembershipChangeRequest {
    public enum Operation {
        ADD,
        REMOVE
    }

    private long term;
    private NodeId leaderId;
    private Operation operation;
    private NodeId target;

    public MembershipChangeRequest() {
    }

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
