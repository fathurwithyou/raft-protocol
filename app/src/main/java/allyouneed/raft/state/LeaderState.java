package allyouneed.raft.state;

import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.AppendEntriesResponse;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.raft.rpc.RequestVoteResponse;

/**
 * Leader role behavior stub. Will push heartbeats and replicate logs.
 */
public class LeaderState implements RaftState {
    private final RaftContext context;

    public LeaderState(RaftContext context) {
        this.context = context;
    }

    @Override
    public void onEnter() {
        context.getHeartbeatScheduler().start(this::sendHeartbeats);
    }

    @Override
    public void onExit() {
        context.getHeartbeatScheduler().stop();
    }

    @Override
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        // If another leader appears with higher term, step down.
        if (request.getTerm() > context.getCurrentTerm()) {
            context.setCurrentTerm(request.getTerm());
            context.transitionTo(new FollowerState(context));
            return context.getCurrentState().handleAppendEntries(request);
        }
        return new AppendEntriesResponse(context.getCurrentTerm(), false, context.getLogStorage().lastIndex());
    }

    @Override
    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        // Leaders ignore vote requests for now unless higher term.
        if (request.getTerm() > context.getCurrentTerm()) {
            context.setCurrentTerm(request.getTerm());
            context.transitionTo(new FollowerState(context));
            return context.getCurrentState().handleRequestVote(request);
        }
        return new RequestVoteResponse(context.getCurrentTerm(), false, "already leader");
    }

    @Override
    public void onElectionTimeout() {
        // Leaders should not get election timeout; ignore.
    }

    private void sendHeartbeats() {
        // TODO: send AppendEntries (heartbeat) to peers.
    }
}
