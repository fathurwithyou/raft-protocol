package allyouneed.raft.state;

import allyouneed.common.NodeId;

/**
 * In-memory implementation of PersistentState (for testing).
 * Does not actually persist across restarts.
 */
public class InMemoryPersistentState implements PersistentState {
    private long currentTerm = 0;
    private NodeId votedFor = null;

    @Override
    public long loadCurrentTerm() {
        return currentTerm;
    }

    @Override
    public void saveCurrentTerm(long term) {
        this.currentTerm = term;
    }

    @Override
    public NodeId loadVotedFor() {
        return votedFor;
    }

    @Override
    public void saveVotedFor(NodeId votedFor) {
        this.votedFor = votedFor;
    }

    @Override
    public void clearVotedFor() {
        this.votedFor = null;
    }
}
