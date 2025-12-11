package allyouneed.raft.state;

import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.AppendEntriesResponse;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.raft.rpc.RequestVoteResponse;
import allyouneed.util.LoggerFactory;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.CompletableFuture;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Candidate role behavior stub. Will be extended with vote collection.
 */
public class CandidateState implements RaftState {
    private final RaftContext context;
    private final AtomicInteger votes = new AtomicInteger(0);
    private final LoggerFactory.Logger logger = LoggerFactory.getLogger(CandidateState.class);

    public CandidateState(RaftContext context) {
        this.context = context;
    }

    @Override
    public void onEnter() {
        long jitter = ThreadLocalRandom.current().nextLong(150, 500);
        try {
            Thread.sleep(jitter);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }
        long newTerm = context.getCurrentTerm() + 1;
        context.setCurrentTerm(newTerm);
        context.setVotedFor(context.getSelfId());
        votes.set(1); // vote for self
        context.setLeaderId(null);
        logger.info("Became candidate term=%d", newTerm);

        // Only self-elect if this is a single-node cluster (no peers)
        if (context.getPeers().isEmpty() && votes.get() >= context.quorumSize()) {
            logger.info("Single-node self-election succeeded");
            context.transitionTo(new LeaderState(context));
            return;
        }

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

        // Send RequestVote RPCs in parallel to all peers (per Raft spec)
        List<CompletableFuture<Void>> futures = context.getPeers().stream()
                .map(peer -> CompletableFuture.runAsync(() -> {
                    try {
                        RequestVoteResponse resp = context.getTransport().sendRequestVote(peer, req);
                        handleVoteResponse(resp);
                    } catch (Exception e) {
                        // Transport errors count as no vote.
                        logger.info("Failed to get vote from %s: %s", peer, e.getMessage());
                    }
                }))
                .collect(Collectors.toList());

        // Wait for all responses (or failures) to complete
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
    }

    private synchronized void handleVoteResponse(RequestVoteResponse resp) {
        // If we already transitioned out of candidate state, ignore
        if (!(context.getCurrentState() instanceof CandidateState)) {
            return;
        }

        if (resp.getTerm() > context.getCurrentTerm()) {
            context.setCurrentTerm(resp.getTerm());
            context.transitionTo(new FollowerState(context));
            return;
        }

        if (resp.isVoteGranted()) {
            int count = votes.incrementAndGet();
            logger.info("Received vote, total=%d quorum=%d", count, context.quorumSize());
            if (count >= context.quorumSize()) {
                logger.info("Won election with %d votes", count);
                context.transitionTo(new LeaderState(context));
            }
        }
    }
}
