package allyouneed.raft.persistence;

import allyouneed.common.NodeId;

public record PersistentState(long currentTerm, NodeId votedFor) {
}
