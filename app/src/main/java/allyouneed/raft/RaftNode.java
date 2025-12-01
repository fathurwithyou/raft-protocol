package allyouneed.raft;

import allyouneed.common.NodeId;
import allyouneed.common.ClientRequest;
import allyouneed.common.ClientResponse;
import allyouneed.common.ResultStatus;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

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
                    HeartbeatScheduler heartbeatScheduler,
                    allyouneed.raft.state.PersistentState persistentState) {
        Objects.requireNonNull(peers, "peers");
        this.context = new RaftContext(selfId, logStorage, stateMachine, transport, electionTimer, heartbeatScheduler, persistentState);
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
        allyouneed.raft.state.PersistentState persistentState = new allyouneed.raft.state.InMemoryPersistentState();
        return new RaftNode(selfId, peers, transport, sm, storage, electionTimer, heartbeatScheduler, persistentState);
    }

    /**
     * Create RaftNode with file-based persistent state.
     */
    public static RaftNode withFilePersistence(NodeId selfId, List<NodeId> peers, RaftTransport transport, java.nio.file.Path dataDir) {
        LogStorage storage = new InMemoryLogStorage();
        StateMachine sm = new RaftStateMachine();
        ElectionTimer electionTimer = new ElectionTimer(Duration.ofMillis(150), Duration.ofMillis(300));
        HeartbeatScheduler heartbeatScheduler = new HeartbeatScheduler(Duration.ofMillis(50));
        java.nio.file.Path stateFile = dataDir.resolve("raft-state.json");
        allyouneed.raft.state.PersistentState persistentState = new allyouneed.raft.state.FilePersistentState(stateFile);
        return new RaftNode(selfId, peers, transport, sm, storage, electionTimer, heartbeatScheduler, persistentState);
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
        boolean isLeader = context.getCurrentState() instanceof allyouneed.raft.state.LeaderState;
        if (!isLeader) {
            return new ClientResponse(ResultStatus.REDIRECT, "Not leader", null, context.getLeaderId());
        }
        long newIndex = appendClientCommand(request);
        
        // Wait for quorum-based commit with timeout
        CompletableFuture<Void> commitFuture = context.waitForCommit(newIndex);
        try {
            commitFuture.get(2000, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return new ClientResponse(ResultStatus.TIMEOUT, "Commit timeout", null, context.getSelfId());
        } catch (Exception e) {
            return new ClientResponse(ResultStatus.ERROR, "Commit failed: " + e.getMessage(), null, context.getSelfId());
        }
        
        Object result = readResultAfterCommit(request);
        return new ClientResponse(ResultStatus.SUCCESS, "OK", result, context.getSelfId());
    }

    public ClientResponse requestLog() {
        boolean isLeader = context.getCurrentState() instanceof allyouneed.raft.state.LeaderState;
        if (!isLeader) {
            return new ClientResponse(ResultStatus.REDIRECT, "Not leader", null, context.getLeaderId());
        }
        return new ClientResponse(ResultStatus.SUCCESS, "OK", context.getLogStorage().sliceFrom(1), context.getSelfId());
    }

    public ClientResponse handleMembershipChange(MembershipChange change) {
        boolean isLeader = context.getCurrentState() instanceof allyouneed.raft.state.LeaderState;
        if (!isLeader) {
            return new ClientResponse(ResultStatus.REDIRECT, "Not leader", null, context.getLeaderId());
        }

        // Encode membership change as JSON
        String json = allyouneed.util.JsonUtils.toJson(change);
        byte[] data = json.getBytes(java.nio.charset.StandardCharsets.UTF_8);

        // Append to log
        long index = context.getLogStorage().lastIndex() + 1;
        long term = context.getCurrentTerm();
        context.getLogStorage().append(new allyouneed.raft.log.LogEntry(index, term, allyouneed.raft.log.LogEntry.Type.MEMBERSHIP, data));
        context.updateMatchIndex(context.getSelfId(), index);

        // Wait for commit
        CompletableFuture<Void> commitFuture = context.waitForCommit(index);
        try {
            commitFuture.get(2000, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return new ClientResponse(ResultStatus.TIMEOUT, "Membership change timeout", null, context.getSelfId());
        } catch (Exception e) {
            return new ClientResponse(ResultStatus.ERROR, "Membership change failed: " + e.getMessage(), null, context.getSelfId());
        }

        return new ClientResponse(ResultStatus.SUCCESS, "Membership change applied", null, context.getSelfId());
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

    private Object readResultAfterCommit(ClientRequest request) {
        String op = request.getCommand().toUpperCase();
        if (context.getStateMachine() instanceof RaftStateMachine sm) {
            switch (op) {
                case "GET":
                    return sm.getStore().get(request.getKey());
                case "STRLEN":
                    return sm.getStore().strlen(request.getKey());
                case "DEL":
                    return sm.getStore().del(request.getKey());
                case "PING":
                    return sm.getStore().ping();
                default:
                    return "OK";
            }
        }
        return null;
    }

    public void shutdown() {
        context.getHeartbeatScheduler().shutdown();
        context.getElectionTimer().stop();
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

    public boolean isLeader() {
        return context.getCurrentState() instanceof allyouneed.raft.state.LeaderState;
    }

    public boolean isFollower() {
        return context.getCurrentState() instanceof allyouneed.raft.state.FollowerState;
    }

    public boolean isCandidate() {
        return context.getCurrentState() instanceof allyouneed.raft.state.CandidateState;
    }

    public long getCurrentTerm() {
        return context.getCurrentTerm();
    }

    public NodeId getSelfId() {
        return context.getSelfId();
    }

    public long getLogSize() {
        return context.getLogStorage().lastIndex();
    }

    public long getCommitIndex() {
        return context.getCommitIndex();
    }
}
