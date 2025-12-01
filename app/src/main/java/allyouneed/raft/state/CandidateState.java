package allyouneed.raft.state;

import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.AppendEntriesResponse;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.raft.rpc.RequestVoteResponse;
import allyouneed.util.LoggerFactory;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Candidate role behavior stub. Will be extended with vote collection.
 */
public class CandidateState implements RaftState {
    private static final LoggerFactory.Logger logger = LoggerFactory.getLogger(CandidateState.class);
    private final RaftContext context;
    private final AtomicInteger votes = new AtomicInteger(0);

    public CandidateState(RaftContext context) {
        this.context = context;
    }

    @Override
    public void onEnter() {
        long newTerm = context.getCurrentTerm() + 1;
        context.setCurrentTerm(newTerm);
        context.setVotedFor(context.getSelfId());
        votes.set(1); // vote for self
        context.setLeaderId(null);
        logger.info("[%s] Transitioned to CANDIDATE (term=%d, quorum=%d)", 
                context.getSelfId(), newTerm, context.quorumSize());
        requestVotes(newTerm);
        context.getElectionTimer().reset();
    }

    @Override
    public void onExit() {
        // no-op for now
    }

    @Override
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        // Step down to follower when seeing a valid leader.
        if (request.getTerm() >= context.getCurrentTerm()) {
            context.setCurrentTerm(request.getTerm());
            context.transitionTo(new FollowerState(context));
            return context.getCurrentState().handleAppendEntries(request);
        }
        return new AppendEntriesResponse(context.getCurrentTerm(), false, context.getLogStorage().lastIndex());
    }

    @Override
    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        if (request.getTerm() > context.getCurrentTerm()) {
            context.setCurrentTerm(request.getTerm());
            context.transitionTo(new FollowerState(context));
            return context.getCurrentState().handleRequestVote(request);
        }
        return new RequestVoteResponse(context.getCurrentTerm(), false, "already candidate");
    }

    @Override
    public void onElectionTimeout() {
        context.transitionTo(new CandidateState(context));
    }

    private void requestVotes(long term) {
        long lastIndex = context.lastLogIndex();
        long lastTerm = context.lastLogTerm();
        RequestVoteRequest req = new RequestVoteRequest(term, context.getSelfId(), lastIndex, lastTerm);

        for (var peer : context.getPeers()) {
            try {
                RequestVoteResponse resp = context.getTransport().sendRequestVote(peer, req);
                if (resp.getTerm() > context.getCurrentTerm()) {
                    context.setCurrentTerm(resp.getTerm());
                    context.transitionTo(new FollowerState(context));
                    return;
                }
                if (resp.isVoteGranted()) {
                    int count = votes.incrementAndGet();
                    logger.info("[%s] Received vote from %s (votes=%d/%d)", 
                            context.getSelfId(), peer, count, context.quorumSize());
                    if (count >= context.quorumSize()) {
                        logger.info("[%s] Won election with %d votes, becoming LEADER", 
                                context.getSelfId(), count);
                        context.transitionTo(new LeaderState(context));
                        return;
                    }
                }
            } catch (Exception ignored) {
                // Transport errors count as no vote.
            }
        }
    }
}
