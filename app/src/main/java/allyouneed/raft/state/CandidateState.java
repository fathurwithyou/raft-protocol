package allyouneed.raft.state;

import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.AppendEntriesResponse;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.raft.rpc.RequestVoteResponse;

/**
 * Candidate role behavior stub. Will be extended with vote collection.
 */
public class CandidateState implements RaftState {
    private final RaftContext context;

    public CandidateState(RaftContext context) {
        this.context = context;
    }

    @Override
    public void onEnter() {
        // TODO: start election logic
        context.getElectionTimer().reset();
    }

    @Override
    public void onExit() {
        // no-op for now
    }

    @Override
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        // Step down to follower when seeing a valid leader.
        context.transitionTo(new FollowerState(context));
        return context.getCurrentState().handleAppendEntries(request);
    }

    @Override
    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        // TODO: implement vote rules while candidate
        return new RequestVoteResponse(context.getCurrentTerm(), false, "not implemented");
    }

    @Override
    public void onElectionTimeout() {
        context.transitionTo(new CandidateState(context));
    }
}
