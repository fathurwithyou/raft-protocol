package allyouneed.raft.state;

import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.AppendEntriesResponse;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.raft.rpc.RequestVoteResponse;
import allyouneed.util.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Candidate role behavior.
 */
public class CandidateState implements RaftState {
    private final RaftContext context;
    private final AtomicInteger votes = new AtomicInteger(0);
    private volatile boolean hasTransitioned = false;
    private final LoggerFactory.Logger logger = LoggerFactory.getLogger(CandidateState.class);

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
        logger.info("Became candidate term=%d", newTerm);

        if (checkForVictory()) {
            return;
        }

        requestVotes(newTerm);
        context.getElectionTimer().reset();
    }

    @Override
    public void onExit() {
    }

    @Override
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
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
            CompletableFuture.runAsync(() -> {
                try {
                    RequestVoteResponse resp = context.getTransport().sendRequestVote(peer, req);
                    handleVoteResponse(resp);
                } catch (Exception e) {
                    logger.info("Failed to get vote from %s: %s", peer, e.getMessage());
                }
            });
        }
    }

    private synchronized void handleVoteResponse(RequestVoteResponse resp) {
        // Prevent race condition: ensure we're still a candidate and haven't transitioned yet
        if (!(context.getCurrentState() instanceof CandidateState) || hasTransitioned) {
            return;
        }

        if (resp.getTerm() > context.getCurrentTerm()) {
            hasTransitioned = true;
            context.setCurrentTerm(resp.getTerm());
            context.transitionTo(new FollowerState(context));
            return;
        }

        if (resp.isVoteGranted()) {
            votes.incrementAndGet();
            checkForVictory();
        }
    }

    private boolean checkForVictory() {
        if (hasTransitioned) {
            return false;
        }

        int count = votes.get();
        if (count >= context.quorumSize()) {
            hasTransitioned = true;
            logger.info("Won election with %d votes", count);
            context.transitionTo(new LeaderState(context));
            return true;
        }
        return false;
    }
}