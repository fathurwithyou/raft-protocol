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
import allyouneed.util.LoggerFactory;

/**
 * HTTP-based implementation of RaftTransport using JsonUtils for serialization.
 */
public class HttpRaftTransport implements RaftTransport {
    private final LoggerFactory.Logger logger = LoggerFactory.getLogger(HttpRaftTransport.class);

    public HttpRaftTransport(String host, int port) {
    }

    @Override
    public AppendEntriesResponse sendAppendEntries(NodeId target, AppendEntriesRequest request) {
        String body = JsonUtils.toJson(request);
        String response = new HttpRpcClient(target.getHost(), target.getPort()).post("/raft/appendEntries", body);
        logger.info("AppendEntries to %s:%d prevIndex=%d entries=%d", target.getHost(), target.getPort(), request.getPrevLogIndex(), request.getEntries().size());
        return JsonUtils.fromJson(response, AppendEntriesResponse.class);
    }

    @Override
    public RequestVoteResponse sendRequestVote(NodeId target, RequestVoteRequest request) {
        String body = JsonUtils.toJson(request);
        String response = new HttpRpcClient(target.getHost(), target.getPort()).post("/raft/requestVote", body);
        logger.info("RequestVote to %s:%d term=%d lastIndex=%d", target.getHost(), target.getPort(), request.getTerm(), request.getLastLogIndex());
        return JsonUtils.fromJson(response, RequestVoteResponse.class);
    }

    @Override
    public MembershipChangeResponse sendMembershipChange(NodeId target, MembershipChangeRequest request) {
        String body = JsonUtils.toJson(request);
        String response = new HttpRpcClient(target.getHost(), target.getPort()).post("/raft/membership", body);
        logger.info("Membership change to %s:%d op=%s target=%s", target.getHost(), target.getPort(), request.getOperation(), request.getTarget());
        return JsonUtils.fromJson(response, MembershipChangeResponse.class);
    }
}
