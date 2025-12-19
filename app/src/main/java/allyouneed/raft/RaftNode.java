package allyouneed.raft;

import allyouneed.common.NodeId;
import allyouneed.common.ClientRequest;
import allyouneed.common.ClientResponse;
import allyouneed.common.ResultStatus;
import allyouneed.raft.log.InMemoryLogStorage;
import allyouneed.raft.log.LogStorage;
import allyouneed.raft.persistence.FilePersistentStateStore;
import allyouneed.raft.persistence.InMemoryPersistentStateStore;
import allyouneed.raft.persistence.PersistentStateStore;
import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.AppendEntriesResponse;
import allyouneed.raft.rpc.MembershipChangeRequest;
import allyouneed.raft.rpc.MembershipChangeResponse;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.raft.rpc.RequestVoteResponse;
import allyouneed.raft.state.FollowerState;
import allyouneed.raft.state.RaftContext;
import allyouneed.raft.timer.ElectionTimer;
import allyouneed.raft.timer.HeartbeatScheduler;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.nio.file.Path;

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
        this(selfId, peers, transport, stateMachine, logStorage, electionTimer, heartbeatScheduler, new InMemoryPersistentStateStore());
    }

    public RaftNode(NodeId selfId,
                    List<NodeId> peers,
                    RaftTransport transport,
                    StateMachine stateMachine,
                    LogStorage logStorage,
                    ElectionTimer electionTimer,
                    HeartbeatScheduler heartbeatScheduler,
                    PersistentStateStore persistentStateStore) {
        Objects.requireNonNull(peers, "peers");
        this.context = new RaftContext(selfId, logStorage, stateMachine, transport, electionTimer, heartbeatScheduler, persistentStateStore);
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
        ElectionTimer electionTimer = new ElectionTimer(Duration.ofMillis(400), Duration.ofMillis(800)); // wider window to reduce split votes
        HeartbeatScheduler heartbeatScheduler = new HeartbeatScheduler(Duration.ofMillis(50));
        Path statePath = Path.of("app", "data", "node-" + selfId.getPort(), "raft-state.json");
        PersistentStateStore stateStore = new FilePersistentStateStore(statePath);
        return new RaftNode(selfId, peers, transport, sm, storage, electionTimer, heartbeatScheduler, stateStore);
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

    public ClientResponse handleClient(ClientRequest request) {
        if (!(context.getCurrentState() instanceof allyouneed.raft.state.LeaderState leaderState)) {
            return new ClientResponse(ResultStatus.REDIRECT, "Not leader", null, context.getLeaderId());
        }
        long newIndex = appendClientCommand(request);
        boolean committed = leaderState.replicateUntilCommitted(newIndex);
        if (!committed) {
            return new ClientResponse(ResultStatus.ERROR, "Failed to reach quorum for commit", null, context.getSelfId());
        }
        Object result = context.consumeAppliedResult(newIndex);
        return new ClientResponse(ResultStatus.SUCCESS, "OK", result, context.getSelfId());
    }

    public ClientResponse requestLog() {
        boolean isLeader = context.getCurrentState() instanceof allyouneed.raft.state.LeaderState;
        if (!isLeader) {
            return new ClientResponse(ResultStatus.REDIRECT, "Not leader", null, context.getLeaderId());
        }
        return new ClientResponse(ResultStatus.SUCCESS, "OK", context.getLogStorage().sliceFrom(1), context.getSelfId());
    }

    public MembershipChangeResponse handleMembershipChange(MembershipChangeRequest request) {
        if (!(context.getCurrentState() instanceof allyouneed.raft.state.LeaderState leaderState)) {
            return new MembershipChangeResponse(context.getCurrentTerm(), false, "Not leader", context.getLeaderId());
        }
        MembershipChangeRequest normalized = new MembershipChangeRequest(context.getCurrentTerm(), context.getSelfId(), request.getOperation(), request.getTarget());
        long index = appendMembershipEntry(normalized);
        boolean committed = leaderState.replicateUntilCommitted(index);
        if (!committed) {
            return new MembershipChangeResponse(context.getCurrentTerm(), false, "Failed to reach quorum for membership change", context.getSelfId());
        }
        return new MembershipChangeResponse(context.getCurrentTerm(), true, "Membership updated", context.getSelfId());
    }

    private long appendClientCommand(ClientRequest request) {
        String verb = request.getCommand();
        String key = request.getKey();
        String value = request.getValue();
        byte[] data = RaftStateMachine.encode(verb, key, value);
        long index = context.getLogStorage().lastIndex() + 1;
        long term = context.getCurrentTerm();
        context.getLogStorage().append(new allyouneed.raft.log.LogEntry(index, term, allyouneed.raft.log.LogEntry.Type.NORMAL, data));
        context.updateMatchIndex(context.getSelfId(), index);
        return index;
    }

    private long appendMembershipEntry(MembershipChangeRequest request) {
        byte[] data = allyouneed.util.JsonUtils.toJson(request).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        long index = context.getLogStorage().lastIndex() + 1;
        long term = context.getCurrentTerm();
        context.getLogStorage().append(new allyouneed.raft.log.LogEntry(index, term, allyouneed.raft.log.LogEntry.Type.MEMBERSHIP, data));
        context.updateMatchIndex(context.getSelfId(), index);
        return index;
    }

    public void shutdown() {
        context.getHeartbeatScheduler().shutdown();
        context.getElectionTimer().stop();
    }

    public long getCommitIndex() {
        return context.getCommitIndex();
    }

    public StateMachine getStateMachine() {
        return context.getStateMachine();
    }

    public allyouneed.raft.log.LogStorage getLogStorage() {
        return context.getLogStorage();
    }

    public NodeId getSelfId() {
        return context.getSelfId();
    }

    /**
     * For testing only: forcefully become leader without election.
     */
    public void forceLeaderForTest() {
        context.transitionTo(new allyouneed.raft.state.LeaderState(context));
    }

    /**
     * For testing only: another alias to force leader (used to bust caches).
     */
    public void becomeLeaderForTest() {
        forceLeaderForTest();
    }
}
