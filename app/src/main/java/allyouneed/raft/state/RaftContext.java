package allyouneed.raft.state;

import allyouneed.common.NodeId;
import allyouneed.raft.RaftTransport;
import allyouneed.raft.StateMachine;
import allyouneed.raft.log.LogStorage;
import allyouneed.raft.timer.ElectionTimer;
import allyouneed.raft.timer.HeartbeatScheduler;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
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

    public synchronized void setPeers(List<NodeId> peers) {
        this.peers.clear();
        this.peers.addAll(peers);
    }

    public synchronized List<NodeId> getPeers() {
        return Collections.unmodifiableList(new ArrayList<>(peers));
    }
}
