package allyouneed.raft.state;

import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.AppendEntriesResponse;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.raft.rpc.RequestVoteResponse;

/**
 * State pattern for Raft roles (Follower, Candidate, Leader).
 */
public interface RaftState {
    void onEnter();

    void onExit();

    AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request);

    RequestVoteResponse handleRequestVote(RequestVoteRequest request);

    /**
     * Called by context when election timer fires.
     */
    void onElectionTimeout();
}
