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
import allyouneed.util.RetryPolicy;

/**
 * HTTP-based implementation of RaftTransport using JsonUtils for serialization.
 * Includes retry logic and timeout handling for resilience.
 */
public class HttpRaftTransport implements RaftTransport {
    private static final LoggerFactory.Logger logger = LoggerFactory.getLogger(HttpRaftTransport.class);
    private final RetryPolicy retryPolicy;
    
    public HttpRaftTransport(String host, int port) {
        this.retryPolicy = RetryPolicy.defaultPolicy();
    }

    @Override
    public AppendEntriesResponse sendAppendEntries(NodeId target, AppendEntriesRequest request) {
        try {
            return retryPolicy.execute(() -> {
                try {
                    String body = JsonUtils.toJson(request);
                    String response = new HttpRpcClient(target.getHost(), target.getPort()).post("/raft/appendEntries", body);
                    return JsonUtils.fromJson(response, AppendEntriesResponse.class);
                } catch (Exception e) {
                    logger.debug("AppendEntries to %s failed: %s", target, e.getMessage());
                    throw e;
                }
            });
        } catch (Exception e) {
            logger.warn("AppendEntries to %s failed after retries: %s", target, e.getMessage());
            throw new RuntimeException("Failed to send AppendEntries to " + target, e);
        }
    }

    @Override
    public RequestVoteResponse sendRequestVote(NodeId target, RequestVoteRequest request) {
        try {
            return retryPolicy.execute(() -> {
                try {
                    String body = JsonUtils.toJson(request);
                    String response = new HttpRpcClient(target.getHost(), target.getPort()).post("/raft/requestVote", body);
                    return JsonUtils.fromJson(response, RequestVoteResponse.class);
                } catch (Exception e) {
                    logger.debug("RequestVote to %s failed: %s", target, e.getMessage());
                    throw e;
                }
            });
        } catch (Exception e) {
            logger.warn("RequestVote to %s failed after retries: %s", target, e.getMessage());
            throw new RuntimeException("Failed to send RequestVote to " + target, e);
        }
    }

    @Override
    public MembershipChangeResponse sendMembershipChange(NodeId target, MembershipChangeRequest request) {
        try {
            return retryPolicy.execute(() -> {
                try {
                    String body = JsonUtils.toJson(request);
                    String response = new HttpRpcClient(target.getHost(), target.getPort()).post("/raft/membership", body);
                    return JsonUtils.fromJson(response, MembershipChangeResponse.class);
                } catch (Exception e) {
                    logger.debug("MembershipChange to %s failed: %s", target, e.getMessage());
                    throw e;
                }
            });
        } catch (Exception e) {
            logger.warn("MembershipChange to %s failed after retries: %s", target, e.getMessage());
            throw new RuntimeException("Failed to send MembershipChange to " + target, e);
        }
    }
}
