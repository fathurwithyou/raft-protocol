package allyouneed.raft.persistence;

import allyouneed.common.NodeId;
import java.util.List;

public record PersistentState(long currentTerm, NodeId votedFor, List<NodeId> peers) {
}