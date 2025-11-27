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

    public ClientResponse handleClient(ClientRequest request) {
        boolean isLeader = context.getCurrentState() instanceof allyouneed.raft.state.LeaderState;
        if (!isLeader) {
            return new ClientResponse(ResultStatus.REDIRECT, "Not leader", null, context.getLeaderId());
        }
        long newIndex = appendClientCommand(request);
        waitForCommit(newIndex);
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

    private void waitForCommit(long targetIndex) {
        long timeoutMs = 2000;
        long start = System.currentTimeMillis();
        while (System.currentTimeMillis() - start < timeoutMs) {
            if (context.getCommitIndex() >= targetIndex) {
                return;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
                return;
            }
        }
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
}
