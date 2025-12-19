package allyouneed.raft.state;

import allyouneed.common.NodeId;
import allyouneed.raft.RaftTransport;
import allyouneed.raft.StateMachine;
import allyouneed.raft.log.LogStorage;
import allyouneed.raft.log.LogEntry;
import allyouneed.raft.persistence.InMemoryPersistentStateStore;
import allyouneed.raft.persistence.PersistentState;
import allyouneed.raft.persistence.PersistentStateStore;
import allyouneed.raft.rpc.MembershipChangeRequest;
import allyouneed.raft.timer.ElectionTimer;
import allyouneed.raft.timer.HeartbeatScheduler;
import allyouneed.util.JsonUtils;
import allyouneed.util.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

public class RaftContext {
    private final NodeId selfId;
    private final LogStorage logStorage;
    private final StateMachine stateMachine;
    private final RaftTransport transport;
    private final ElectionTimer electionTimer;
    private final HeartbeatScheduler heartbeatScheduler;
    private final PersistentStateStore persistentStateStore;
    private final LoggerFactory.Logger logger = LoggerFactory.getLogger(RaftContext.class);

    private volatile long currentTerm = 0;
    private volatile NodeId votedFor = null;
    private volatile long commitIndex = 0;
    private volatile long lastApplied = 0;
    private volatile NodeId leaderId = null;

    private volatile RaftState currentState;
    private final List<NodeId> peers = new ArrayList<>();
    private final Map<NodeId, Long> nextIndex = new HashMap<>();
    private final Map<NodeId, Long> matchIndex = new HashMap<>();
    private final Map<Long, Object> appliedResults = new HashMap<>();

    public RaftContext(NodeId selfId,
                       LogStorage logStorage,
                       StateMachine stateMachine,
                       RaftTransport transport,
                       ElectionTimer electionTimer,
                       HeartbeatScheduler heartbeatScheduler,
                       PersistentStateStore persistentStateStore) {
        this.selfId = Objects.requireNonNull(selfId, "selfId");
        this.logStorage = Objects.requireNonNull(logStorage, "logStorage");
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
        this.transport = Objects.requireNonNull(transport, "transport");
        this.electionTimer = Objects.requireNonNull(electionTimer, "electionTimer");
        this.heartbeatScheduler = Objects.requireNonNull(heartbeatScheduler, "heartbeatScheduler");
        this.persistentStateStore = persistentStateStore == null ? new InMemoryPersistentStateStore() : persistentStateStore;
        
        restorePersistentState();
    }

    public synchronized void transitionTo(RaftState newState) {
        String from = currentState == null ? "none" : currentState.getClass().getSimpleName();
        String to = newState == null ? "none" : newState.getClass().getSimpleName();
        logger.info("State transition %s -> %s (term %d)", from, to, currentTerm);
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
        persistState();
    }

    public synchronized NodeId getVotedFor() {
        return votedFor;
    }

    public synchronized void setVotedFor(NodeId votedFor) {
        this.votedFor = votedFor;
        persistState();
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
    
    public synchronized void ensureLeaderStateMaps(long lastLogIndex) {
        nextIndex.keySet().removeIf(id -> !peers.contains(id));
        matchIndex.keySet().removeIf(id -> !peers.contains(id));
        for (NodeId peer : peers) {
            nextIndex.putIfAbsent(peer, lastLogIndex + 1);
            matchIndex.putIfAbsent(peer, 0L);
        }
        matchIndex.put(selfId, lastLogIndex);
    }

    public synchronized Map<NodeId, Long> getNextIndexSnapshot() {
        return new HashMap<>(nextIndex);
    }

    public synchronized long getNextIndex(NodeId peer) {
        return nextIndex.getOrDefault(peer, 1L);
    }

    public synchronized Map<NodeId, Long> getMatchIndexSnapshot() {
        return new HashMap<>(matchIndex);
    }

    public synchronized void updateNextIndex(NodeId peer, long newNext) {
        nextIndex.put(peer, newNext);
    }

    public synchronized void updateMatchIndex(NodeId peer, long matched) {
        matchIndex.put(peer, matched);
    }

    public synchronized int countReplicatedAtLeast(long index) {
        int count = 0;
        for (long matched : matchIndex.values()) {
            if (matched >= index) {
                count++;
            }
        }
        if (!matchIndex.containsKey(selfId) && lastLogIndex() >= index) {
            count++;
        }
        return count;
    }

    public synchronized long computeCommitIndex(long currentTerm) {
        List<Long> indices = new ArrayList<>(matchIndex.values());
        if (indices.isEmpty()) {
            return commitIndex;
        }
        indices.sort(Long::compareTo);
        int pos = indices.size() - quorumSize();
        if (pos < 0) {
            pos = 0;
        }

        // Additional safety check to prevent IndexOutOfBoundsException
        if (pos >= indices.size()) {
            return commitIndex;
        }

        long candidateIndex = indices.get(pos);

        // Per Raft paper section 5.4.2: Only commit entries from current term by counting replicas
        // Entries from previous terms are committed indirectly once an entry from current term is committed
        if (candidateIndex > commitIndex) {
            java.util.Optional<LogEntry> entry = logStorage.get(candidateIndex);
            if (entry.isPresent() && entry.get().getTerm() == currentTerm) {
                return candidateIndex;
            }
        }

        return commitIndex;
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
            logStorage.get(next).ifPresent(entry -> {
                if (entry.getType() == LogEntry.Type.MEMBERSHIP) {
                    applyMembershipEntry(entry);
                } else {
                    Object result = stateMachine.apply(entry);
                    appliedResults.put(entry.getIndex(), result);
                    logger.info("Applied log index=%d term=%d type=%s", entry.getIndex(), entry.getTerm(), entry.getType());
                }
            });
            lastApplied = next;
        }
    }

    private void applyMembershipEntry(LogEntry entry) {
        MembershipChangeRequest change = JsonUtils.fromJson(new String(entry.getData(), java.nio.charset.StandardCharsets.UTF_8), MembershipChangeRequest.class);
        
        boolean isSelfTarget = change.getTarget().equals(selfId) || 
                               change.getTarget().toString().equals(selfId.toString());

        if (change.getOperation() == MembershipChangeRequest.Operation.REMOVE && isSelfTarget) {
            logger.info("I have been removed from the cluster. Shutting down in 1s...");
            new Thread(() -> {
                try {
                    Thread.sleep(1000); 
                } catch (InterruptedException ignored) {}
                
                if (Boolean.getBoolean("raft.test.mode")) {
                    logger.info("Test mode detected: Skipping System.exit(0). Stopping timers instead.");
                    heartbeatScheduler.stop();
                    electionTimer.stop();
                } else {
                    System.exit(0);
                }
            }).start();
            
            if (currentState instanceof LeaderState) {
                transitionTo(new FollowerState(this));
            }
            return; 
        }

        List<NodeId> updatedPeers = new ArrayList<>(peers);
        if (change.getOperation() == MembershipChangeRequest.Operation.ADD) {
            boolean alreadyExists = updatedPeers.stream().anyMatch(p -> 
                p.equals(change.getTarget()) || p.toString().equals(change.getTarget().toString()));
                
            if (!isSelfTarget && !alreadyExists) {
                updatedPeers.add(change.getTarget());
            }
        } else if (change.getOperation() == MembershipChangeRequest.Operation.REMOVE) {
            updatedPeers = updatedPeers.stream()
                .filter(p -> !p.equals(change.getTarget()) && !p.toString().equals(change.getTarget().toString()))
                .collect(Collectors.toList());
        }
        
        peers.clear();
        peers.addAll(updatedPeers);
        
        persistState();
        
        logger.info("Applied membership change %s %s, peers=%s", change.getOperation(), change.getTarget(), peers);
        
        if (currentState instanceof LeaderState) {
            ensureLeaderStateMaps(lastLogIndex());
        }
    }

    public synchronized Object consumeAppliedResult(long index) {
        return appliedResults.remove(index);
    }

    private void restorePersistentState() {
        PersistentState stored = persistentStateStore.load().orElse(null);
        if (stored != null) {
            this.currentTerm = stored.currentTerm();
            this.votedFor = stored.votedFor();
            
            if (stored.peers() != null && !stored.peers().isEmpty()) {
                this.peers.clear();
                this.peers.addAll(stored.peers());
                logger.info("Restored configuration with %d peers: %s", peers.size(), peers);
            }
        }
    }

    private synchronized void persistState() {
        persistentStateStore.save(new PersistentState(currentTerm, votedFor, new ArrayList<>(peers)));
    }
}