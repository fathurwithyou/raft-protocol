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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Holds Raft node mutable state and shared services for role implementations.
 */
public class RaftContext {
    private static final allyouneed.util.LoggerFactory.Logger logger = allyouneed.util.LoggerFactory.getLogger(RaftContext.class);
    private final NodeId selfId;
    private final LogStorage logStorage;
    private final StateMachine stateMachine;
    private final RaftTransport transport;
    private final ElectionTimer electionTimer;
    private final HeartbeatScheduler heartbeatScheduler;
    private final PersistentState persistentState;

    private volatile long currentTerm = 0;
    private volatile NodeId votedFor = null;
    private volatile long commitIndex = 0;
    private volatile long lastApplied = 0;
    private volatile NodeId leaderId = null;

    private volatile RaftState currentState;
    private final List<NodeId> peers = new ArrayList<>();
    private final Map<NodeId, Long> nextIndex = new HashMap<>();
    private final Map<NodeId, Long> matchIndex = new HashMap<>();
    
    // Tracks pending commit notifications
    private final Map<Long, CompletableFuture<Void>> commitWaiters = new ConcurrentHashMap<>();

    public RaftContext(NodeId selfId,
                       LogStorage logStorage,
                       StateMachine stateMachine,
                       RaftTransport transport,
                       ElectionTimer electionTimer,
                       HeartbeatScheduler heartbeatScheduler,
                       PersistentState persistentState) {
        this.selfId = Objects.requireNonNull(selfId, "selfId");
        this.logStorage = Objects.requireNonNull(logStorage, "logStorage");
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
        this.transport = Objects.requireNonNull(transport, "transport");
        this.electionTimer = Objects.requireNonNull(electionTimer, "electionTimer");
        this.heartbeatScheduler = Objects.requireNonNull(heartbeatScheduler, "heartbeatScheduler");
        this.persistentState = Objects.requireNonNull(persistentState, "persistentState");
        
        // Load persistent state
        this.currentTerm = persistentState.loadCurrentTerm();
        this.votedFor = persistentState.loadVotedFor();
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
        persistentState.saveCurrentTerm(currentTerm);
        persistentState.clearVotedFor();
    }

    public synchronized NodeId getVotedFor() {
        return votedFor;
    }

    public synchronized void setVotedFor(NodeId votedFor) {
        this.votedFor = votedFor;
        if (votedFor == null) {
            persistentState.clearVotedFor();
        } else {
            persistentState.saveVotedFor(votedFor);
        }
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
            notifyCommitWaiters(newCommitIndex);
        }
        applyCommitted();
    }

    private synchronized void applyCommitted() {
        while (lastApplied < commitIndex) {
            long next = lastApplied + 1;
            logStorage.get(next).ifPresent(entry -> {
                if (entry.getType() == allyouneed.raft.log.LogEntry.Type.MEMBERSHIP) {
                    applyMembershipChange(entry);
                } else {
                    logger.debug("[%s] Applying entry %d (term=%d)", selfId, entry.getIndex(), entry.getTerm());
                    stateMachine.apply(entry);
                }
            });
            lastApplied = next;
        }
    }

    private void applyMembershipChange(allyouneed.raft.log.LogEntry entry) {
        try {
            String json = new String(entry.getData(), java.nio.charset.StandardCharsets.UTF_8);
            allyouneed.raft.MembershipChange change = allyouneed.util.JsonUtils.fromJson(json, allyouneed.raft.MembershipChange.class);
            logger.info("[%s] Applying membership change: %s %s", selfId, change.getOperation(), change.getTarget());
            
            if (change.getOperation() == allyouneed.raft.MembershipChange.Operation.ADD) {
                if (!peers.contains(change.getTarget()) && !change.getTarget().equals(selfId)) {
                    peers.add(change.getTarget());
                    // If leader, initialize indices for new peer
                    if (currentState instanceof LeaderState) {
                        nextIndex.put(change.getTarget(), logStorage.lastIndex() + 1);
                        matchIndex.put(change.getTarget(), 0L);
                    }
                }
            } else if (change.getOperation() == allyouneed.raft.MembershipChange.Operation.REMOVE) {
                peers.remove(change.getTarget());
                nextIndex.remove(change.getTarget());
                matchIndex.remove(change.getTarget());
            }
        } catch (Exception e) {
            // Log error but don't crash
            System.err.println("Failed to apply membership change: " + e.getMessage());
        }
    }

    /**
     * Register a waiter for a specific log index to be committed.
     */
    public CompletableFuture<Void> waitForCommit(long index) {
        if (index <= commitIndex) {
            return CompletableFuture.completedFuture(null);
        }
        return commitWaiters.computeIfAbsent(index, k -> new CompletableFuture<>());
    }

    /**
     * Notify all waiters up to the given commit index.
     */
    private void notifyCommitWaiters(long upToIndex) {
        List<Long> completed = new ArrayList<>();
        for (Map.Entry<Long, CompletableFuture<Void>> entry : commitWaiters.entrySet()) {
            if (entry.getKey() <= upToIndex) {
                entry.getValue().complete(null);
                completed.add(entry.getKey());
            }
        }
        completed.forEach(commitWaiters::remove);
    }
}
