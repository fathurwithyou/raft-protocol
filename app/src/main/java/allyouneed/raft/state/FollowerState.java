package allyouneed.raft.state;

import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.AppendEntriesResponse;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.raft.rpc.RequestVoteResponse;
import allyouneed.util.LoggerFactory;

import java.util.Optional;

/**
 * Follower role behavior stub. Detailed Raft logic will be added incrementally.
 */
public class FollowerState implements RaftState {
    private static final LoggerFactory.Logger logger = LoggerFactory.getLogger(FollowerState.class);
    private final RaftContext context;

    public FollowerState(RaftContext context) {
        this.context = context;
    }

    @Override
    public void onEnter() {
        logger.info("[%s] Transitioned to FOLLOWER (term=%d)", context.getSelfId(), context.getCurrentTerm());
        context.getHeartbeatScheduler().stop();
        context.getElectionTimer().reset();
    }

    @Override
    public void onExit() {
        // no-op for now
    }

    @Override
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        logger.debug("[%s] Received AppendEntries from %s (term=%d, prevIdx=%d, entries=%d)", 
                context.getSelfId(), request.getLeaderId(), request.getTerm(), 
                request.getPrevLogIndex(), request.getEntries().size());
        if (request.getTerm() < context.getCurrentTerm()) {
            return new AppendEntriesResponse(context.getCurrentTerm(), false, context.getLogStorage().lastIndex());
        }

        if (request.getTerm() > context.getCurrentTerm()) {
            context.setCurrentTerm(request.getTerm());
        }

        context.setLeaderId(request.getLeaderId());
        context.getElectionTimer().reset();

        long lastIndex = context.getLogStorage().lastIndex();
        if (request.getPrevLogIndex() > lastIndex) {
            return new AppendEntriesResponse(context.getCurrentTerm(), false, lastIndex);
        }

        if (request.getPrevLogIndex() > 0) {
            Optional<allyouneed.raft.log.LogEntry> prevEntry = context.getLogStorage().get(request.getPrevLogIndex());
            if (prevEntry.isPresent() && prevEntry.get().getTerm() != request.getPrevLogTerm()) {
                context.getLogStorage().truncateFrom(request.getPrevLogIndex());
                return new AppendEntriesResponse(context.getCurrentTerm(), false, context.getLogStorage().lastIndex());
            }
        }

        long index = request.getPrevLogIndex();
        for (allyouneed.raft.log.LogEntry entry : request.getEntries()) {
            index += 1;
            Optional<allyouneed.raft.log.LogEntry> existing = context.getLogStorage().get(index);
            if (existing.isPresent() && existing.get().getTerm() != entry.getTerm()) {
                context.getLogStorage().truncateFrom(index);
            }
            if (index > context.getLogStorage().lastIndex()) {
                context.getLogStorage().append(entry);
            }
        }

        long newLastIndex = context.getLogStorage().lastIndex();
        long newCommit = Math.min(request.getLeaderCommit(), newLastIndex);
        context.advanceCommitIndex(newCommit);

        return new AppendEntriesResponse(context.getCurrentTerm(), true, newLastIndex);
    }

    @Override
    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        if (request.getTerm() < context.getCurrentTerm()) {
            return new RequestVoteResponse(context.getCurrentTerm(), false, "stale term");
        }

        if (request.getTerm() > context.getCurrentTerm()) {
            context.setCurrentTerm(request.getTerm());
            context.setVotedFor(null);
        }

        boolean upToDate = isCandidateUpToDate(request.getLastLogTerm(), request.getLastLogIndex());
        boolean canVote = context.getVotedFor() == null || context.getVotedFor().equals(request.getCandidateId());
        if (canVote && upToDate) {
            context.setVotedFor(request.getCandidateId());
            context.getElectionTimer().reset();
            return new RequestVoteResponse(context.getCurrentTerm(), true, "granted");
        }
        return new RequestVoteResponse(context.getCurrentTerm(), false, "already voted or log not up to date");
    }

    @Override
    public void onElectionTimeout() {
        logger.info("[%s] Election timeout, becoming CANDIDATE", context.getSelfId());
        context.transitionTo(new CandidateState(context));
    }

    private boolean isCandidateUpToDate(long candidateTerm, long candidateIndex) {
        long lastTerm = context.lastLogTerm();
        long lastIndex = context.lastLogIndex();
        if (candidateTerm != lastTerm) {
            return candidateTerm > lastTerm;
        }
        return candidateIndex >= lastIndex;
    }
}
