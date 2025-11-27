package allyouneed.raft;

import allyouneed.raft.log.LogEntry;

/**
 * Default state machine placeholder. Will be wired to KeyValueStore.
 */
public class RaftStateMachine implements StateMachine {
    @Override
    public Object apply(LogEntry entry) {
        throw new UnsupportedOperationException("State machine not implemented yet");
    }
}
