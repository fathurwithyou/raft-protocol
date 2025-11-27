package allyouneed.raft.state;

import allyouneed.common.NodeId;
import allyouneed.raft.RaftTransport;
import allyouneed.raft.StateMachine;
import allyouneed.raft.log.LogStorage;
import allyouneed.raft.timer.ElectionTimer;
import allyouneed.raft.timer.HeartbeatScheduler;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Holds Raft node mutable state and shared services for role implementations.
 */
public class RaftContext {
    private final NodeId selfId;
    private final LogStorage logStorage;
    private final StateMachine stateMachine;
    private final RaftTransport transport;
    private final ElectionTimer electionTimer;
    private final HeartbeatScheduler heartbeatScheduler;

    private volatile long currentTerm = 0;
    private volatile NodeId votedFor = null;
    private volatile long commitIndex = 0;
    private volatile long lastApplied = 0;
    private volatile NodeId leaderId = null;

    private volatile RaftState currentState;
    private final List<NodeId> peers = new ArrayList<>();
    private final Map<NodeId, Long> nextIndex = new HashMap<>();
    private final Map<NodeId, Long> matchIndex = new HashMap<>();

    public RaftContext(NodeId selfId,
                       LogStorage logStorage,
                       StateMachine stateMachine,
                       RaftTransport transport,
                       ElectionTimer electionTimer,
                       HeartbeatScheduler heartbeatScheduler) {
        this.selfId = Objects.requireNonNull(selfId, "selfId");
        this.logStorage = Objects.requireNonNull(logStorage, "logStorage");
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
        this.transport = Objects.requireNonNull(transport, "transport");
        this.electionTimer = Objects.requireNonNull(electionTimer, "electionTimer");
        this.heartbeatScheduler = Objects.requireNonNull(heartbeatScheduler, "heartbeatScheduler");
    }

    public synchronized void transitionTo(RaftState newState) {
        if (currentState != null) {
            currentState.onExit();
        }
        currentState = newState;
        if (currentState != null) {
            currentState.onEnter();
        }
    }

    public RaftState getCurrentState() {
        return currentState;
    }

    public NodeId getSelfId() {
        return selfId;
    }

    public LogStorage getLogStorage() {
        return logStorage;
    }

    public StateMachine getStateMachine() {
        return stateMachine;
    }

    public RaftTransport getTransport() {
        return transport;
    }

    public ElectionTimer getElectionTimer() {
        return electionTimer;
    }

    public HeartbeatScheduler getHeartbeatScheduler() {
        return heartbeatScheduler;
    }

    public synchronized long getCurrentTerm() {
        return currentTerm;
    }

    public synchronized void setCurrentTerm(long currentTerm) {
        this.currentTerm = currentTerm;
        this.votedFor = null;
    }

    public synchronized NodeId getVotedFor() {
        return votedFor;
    }

    public synchronized void setVotedFor(NodeId votedFor) {
        this.votedFor = votedFor;
    }

    public synchronized long getCommitIndex() {
        return commitIndex;
    }

    public synchronized void setCommitIndex(long commitIndex) {
        this.commitIndex = commitIndex;
    }

    public synchronized long getLastApplied() {
        return lastApplied;
    }

    public synchronized void setLastApplied(long lastApplied) {
        this.lastApplied = lastApplied;
    }

    public synchronized NodeId getLeaderId() {
        return leaderId;
    }

    public synchronized void setLeaderId(NodeId leaderId) {
        this.leaderId = leaderId;
    }

    public synchronized long lastLogIndex() {
        return logStorage.lastIndex();
    }

    public synchronized long lastLogTerm() {
        return logStorage.lastTerm();
    }

    public synchronized void setPeers(List<NodeId> peers) {
        this.peers.clear();
        this.peers.addAll(peers);
    }

    public synchronized List<NodeId> getPeers() {
        return Collections.unmodifiableList(new ArrayList<>(peers));
    }

    public synchronized int quorumSize() {
        // Majority = floor(N/2) + 1 including self.
        return (peers.size() + 1) / 2 + 1;
    }

    public synchronized void initializeLeaderState(long lastLogIndex) {
        nextIndex.clear();
        matchIndex.clear();
        for (NodeId peer : peers) {
            nextIndex.put(peer, lastLogIndex + 1);
            matchIndex.put(peer, 0L);
        }
        matchIndex.put(selfId, lastLogIndex);
    }

    public synchronized Map<NodeId, Long> getNextIndexSnapshot() {
        return new HashMap<>(nextIndex);
    }

    public synchronized void updateNextIndex(NodeId peer, long newNext) {
        nextIndex.put(peer, newNext);
    }

    public synchronized void updateMatchIndex(NodeId peer, long matched) {
        matchIndex.put(peer, matched);
    }

    public synchronized long computeCommitIndex() {
        // Collect match indices including self, find median (majority).
        List<Long> indices = new ArrayList<>(matchIndex.values());
        indices.add(commitIndex); // ensure commitIndex is considered even if maps empty
        Collections.sort(indices);
        int majorityIndex = indices.size() - quorumSize();
        if (majorityIndex < 0) {
            majorityIndex = 0;
        }
        return indices.get(majorityIndex);
    }

    public synchronized void advanceCommitIndex(long newCommitIndex) {
        if (newCommitIndex > commitIndex) {
            commitIndex = newCommitIndex;
        }
        applyCommitted();
    }

    private synchronized void applyCommitted() {
        while (lastApplied < commitIndex) {
            long next = lastApplied + 1;
            logStorage.get(next).ifPresent(entry -> stateMachine.apply(entry));
            lastApplied = next;
        }
    }
}
