package allyouneed.transport.http;

import allyouneed.common.NodeId;
import allyouneed.raft.RaftTransport;
import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.AppendEntriesResponse;
import allyouneed.raft.rpc.MembershipChangeRequest;
import allyouneed.raft.rpc.MembershipChangeResponse;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.raft.rpc.RequestVoteResponse;
import allyouneed.util.JsonUtils;

/**
 * HTTP-based implementation of RaftTransport using JsonUtils for serialization.
 */
public class HttpRaftTransport implements RaftTransport {
    public HttpRaftTransport(String host, int port) {
    }

    @Override
    public AppendEntriesResponse sendAppendEntries(NodeId target, AppendEntriesRequest request) {
        String body = JsonUtils.toJson(request);
        String response = new HttpRpcClient(target.getHost(), target.getPort()).post("/raft/appendEntries", body);
        return JsonUtils.fromJson(response, AppendEntriesResponse.class);
    }

    @Override
    public RequestVoteResponse sendRequestVote(NodeId target, RequestVoteRequest request) {
        String body = JsonUtils.toJson(request);
        String response = new HttpRpcClient(target.getHost(), target.getPort()).post("/raft/requestVote", body);
        return JsonUtils.fromJson(response, RequestVoteResponse.class);
    }

    @Override
    public MembershipChangeResponse sendMembershipChange(NodeId target, MembershipChangeRequest request) {
        String body = JsonUtils.toJson(request);
        String response = new HttpRpcClient(target.getHost(), target.getPort()).post("/raft/membership", body);
        return JsonUtils.fromJson(response, MembershipChangeResponse.class);
    }
}
