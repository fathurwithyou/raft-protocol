package allyouneed.raft;

import allyouneed.common.NodeId;
import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.AppendEntriesResponse;
import allyouneed.raft.rpc.MembershipChangeRequest;
import allyouneed.raft.rpc.MembershipChangeResponse;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.raft.rpc.RequestVoteResponse;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Simple in-memory transport for running multiple RaftNode instances in-process (useful for unit tests).
 */
public class LocalRaftTransport implements RaftTransport {
    private final Map<NodeId, RaftNode> registry = new ConcurrentHashMap<>();

    public void register(NodeId id, RaftNode node) {
        registry.put(Objects.requireNonNull(id, "id"), Objects.requireNonNull(node, "node"));
    }

    public void unregister(NodeId id) {
        registry.remove(id);
    }

    private RaftNode target(NodeId id) {
        RaftNode node = registry.get(id);
        if (node == null) {
            throw new IllegalStateException("Unknown node " + id);
        }
        return node;
    }

    @Override
    public AppendEntriesResponse sendAppendEntries(NodeId target, AppendEntriesRequest request) {
        return target(target).appendEntries(request);
    }

    @Override
    public RequestVoteResponse sendRequestVote(NodeId target, RequestVoteRequest request) {
        return target(target).requestVote(request);
    }

    @Override
    public MembershipChangeResponse sendMembershipChange(NodeId target, MembershipChangeRequest request) {
        throw new UnsupportedOperationException("Membership not implemented yet");
    }
}
