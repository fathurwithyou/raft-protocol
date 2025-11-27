package allyouneed.raft.state;

import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.AppendEntriesResponse;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.raft.rpc.RequestVoteResponse;

/**
 * Follower role behavior stub. Detailed Raft logic will be added incrementally.
 */
public class FollowerState implements RaftState {
    private final RaftContext context;

    public FollowerState(RaftContext context) {
        this.context = context;
    }

    @Override
    public void onEnter() {
        context.getHeartbeatScheduler().stop();
        context.getElectionTimer().reset();
    }

    @Override
    public void onExit() {
        // no-op for now
    }

    @Override
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        context.setLeaderId(request.getLeaderId());
        context.getElectionTimer().reset();
        // TODO: implement log consistency checks and appends
        long matchIndex = context.getLogStorage().lastIndex();
        return new AppendEntriesResponse(context.getCurrentTerm(), true, matchIndex);
    }

    @Override
    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        // TODO: implement vote rules
        return new RequestVoteResponse(context.getCurrentTerm(), false, "not implemented");
    }

    @Override
    public void onElectionTimeout() {
        context.transitionTo(new CandidateState(context));
    }
}
