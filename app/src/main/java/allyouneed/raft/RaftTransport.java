package allyouneed.raft;

import allyouneed.common.NodeId;
import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.AppendEntriesResponse;
import allyouneed.raft.rpc.MembershipChangeRequest;
import allyouneed.raft.rpc.MembershipChangeResponse;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.raft.rpc.RequestVoteResponse;

/**
 * Transport facade so Raft logic stays decoupled from HTTP/JSON details.
 */
public interface RaftTransport {
    AppendEntriesResponse sendAppendEntries(NodeId target, AppendEntriesRequest request);

    RequestVoteResponse sendRequestVote(NodeId target, RequestVoteRequest request);

    MembershipChangeResponse sendMembershipChange(NodeId target, MembershipChangeRequest request);
}
