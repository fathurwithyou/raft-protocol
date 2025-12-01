package allyouneed.raft.state;

import allyouneed.common.NodeId;

/**
 * Interface for persisting Raft state that must survive crashes.
 */
public interface PersistentState {
    /**
     * Load the current term from persistent storage.
     */
    long loadCurrentTerm();

    /**
     * Save the current term to persistent storage.
     */
    void saveCurrentTerm(long term);

    /**
     * Load the votedFor from persistent storage.
     * Returns null if no vote has been cast.
     */
    NodeId loadVotedFor();

    /**
     * Save the votedFor to persistent storage.
     */
    void saveVotedFor(NodeId votedFor);

    /**
     * Clear the votedFor (set to null).
     */
    void clearVotedFor();
}
