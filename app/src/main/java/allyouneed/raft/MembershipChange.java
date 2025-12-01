package allyouneed.raft;

import allyouneed.common.NodeId;

import java.util.Objects;

/**
 * Represents a membership change operation (ADD or REMOVE a node).
 */
public class MembershipChange {
    public enum Operation {
        ADD,
        REMOVE
    }

    private Operation operation;
    private NodeId target;

    public MembershipChange() {
    }

    public MembershipChange(Operation operation, NodeId target) {
        this.operation = Objects.requireNonNull(operation, "operation");
        this.target = Objects.requireNonNull(target, "target");
    }

    public Operation getOperation() {
        return operation;
    }

    public void setOperation(Operation operation) {
        this.operation = operation;
    }

    public NodeId getTarget() {
        return target;
    }

    public void setTarget(NodeId target) {
        this.target = target;
    }

    @Override
    public String toString() {
        return "MembershipChange{" +
                "operation=" + operation +
                ", target=" + target +
                '}';
    }
}
