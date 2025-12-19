package allyouneed.raft;

import allyouneed.raft.log.LogEntry;

/**
 * Abstraction for applying committed log entries to the replicated state machine.
 */
public interface StateMachine {
    /**
     * Apply a committed entry to the state machine.
     *
     * @param entry committed log entry
     * @return optional result of applying the entry (command specific)
     */
    Object apply(LogEntry entry);
}
