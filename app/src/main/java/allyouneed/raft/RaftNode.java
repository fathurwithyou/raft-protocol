package allyouneed.raft;

import allyouneed.common.NodeId;
import allyouneed.raft.log.InMemoryLogStorage;
import allyouneed.raft.log.LogStorage;
import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.AppendEntriesResponse;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.raft.rpc.RequestVoteResponse;
import allyouneed.raft.state.FollowerState;
import allyouneed.raft.state.RaftContext;
import allyouneed.raft.timer.ElectionTimer;
import allyouneed.raft.timer.HeartbeatScheduler;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Facade for a Raft node, delegating to role-specific state classes.
 */
public class RaftNode {
    private final RaftContext context;

    public RaftNode(NodeId selfId,
                    List<NodeId> peers,
                    RaftTransport transport,
                    StateMachine stateMachine,
                    LogStorage logStorage,
                    ElectionTimer electionTimer,
                    HeartbeatScheduler heartbeatScheduler) {
        Objects.requireNonNull(peers, "peers");
        this.context = new RaftContext(selfId, logStorage, stateMachine, transport, electionTimer, heartbeatScheduler);
        this.context.setPeers(peers);
        this.context.transitionTo(new FollowerState(context));
        startTimers();
    }

    /**
     * Convenience constructor with default in-memory components.
     */
    public static RaftNode withDefaults(NodeId selfId, List<NodeId> peers, RaftTransport transport) {
        LogStorage storage = new InMemoryLogStorage();
        StateMachine sm = new RaftStateMachine();
        ElectionTimer electionTimer = new ElectionTimer(Duration.ofMillis(150), Duration.ofMillis(300));
        HeartbeatScheduler heartbeatScheduler = new HeartbeatScheduler(Duration.ofMillis(50));
        return new RaftNode(selfId, peers, transport, sm, storage, electionTimer, heartbeatScheduler);
    }

    private void startTimers() {
        context.getElectionTimer().start(() -> context.getCurrentState().onElectionTimeout());
    }

    public AppendEntriesResponse appendEntries(AppendEntriesRequest request) {
        return context.getCurrentState().handleAppendEntries(request);
    }

    public RequestVoteResponse requestVote(RequestVoteRequest request) {
        return context.getCurrentState().handleRequestVote(request);
    }

    public void shutdown() {
        context.getHeartbeatScheduler().shutdown();
        context.getElectionTimer().stop();
    }
}
