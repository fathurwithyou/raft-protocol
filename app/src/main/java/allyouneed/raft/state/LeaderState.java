package allyouneed.raft.state;

import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.AppendEntriesResponse;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.raft.rpc.RequestVoteResponse;
import allyouneed.util.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Leader role behavior stub. Will push heartbeats and replicate logs.
 */
public class LeaderState implements RaftState {
    private final RaftContext context;
    private static final long CLIENT_REPLICATION_TIMEOUT_MS = 3000;
    private final LoggerFactory.Logger logger = LoggerFactory.getLogger(LeaderState.class);

    public LeaderState(RaftContext context) {
        this.context = context;
    }

    @Override
    public void onEnter() {
        context.setLeaderId(context.getSelfId());
        context.initializeLeaderState(context.lastLogIndex());
        context.getHeartbeatScheduler().start(this::sendHeartbeats);
        logger.info("Became leader term=%d peers=%s", context.getCurrentTerm(), context.getPeers());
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
        replicateRound(context.getCurrentTerm());
    }

    /**
     * Replicate log to peers until the given entry is stored on a quorum and committed.
     *
     * @return true if entry committed, false on timeout or step down.
     */
    public boolean replicateUntilCommitted(long entryIndex) {
        long deadline = System.currentTimeMillis() + CLIENT_REPLICATION_TIMEOUT_MS;
        long term = context.getCurrentTerm();
        while (System.currentTimeMillis() < deadline) {
            if (replicateRound(term)) {
                return false;
            }
            if (context.countReplicatedAtLeast(entryIndex) >= context.quorumSize()) {
                Optional<allyouneed.raft.log.LogEntry> entry = context.getLogStorage().get(entryIndex);
                if (entry.isPresent() && entry.get().getTerm() == context.getCurrentTerm()) {
                    context.advanceCommitIndex(entryIndex);
                }
                if (context.getCommitIndex() >= entryIndex) {
                    logger.info("Committed entry index=%d via quorum", entryIndex);
                    return true;
                }
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return false;
    }

    /**
     * Execute one replication round to all peers. Returns true if this node steps down.
     */
    private boolean replicateRound(long term) {
        Map<allyouneed.common.NodeId, Long> nextSnapshot = context.getNextIndexSnapshot();
        for (var peerEntry : nextSnapshot.entrySet()) {
            var peer = peerEntry.getKey();
            long nextIndex = peerEntry.getValue();
            long prevIndex = Math.max(0, nextIndex - 1);
            long prevTerm = 0;
            if (prevIndex > 0) {
                Optional<allyouneed.raft.log.LogEntry> prev = context.getLogStorage().get(prevIndex);
                prevTerm = prev.map(allyouneed.raft.log.LogEntry::getTerm).orElse(0L);
            }
            List<allyouneed.raft.log.LogEntry> entries = context.getLogStorage().sliceFrom(nextIndex);
            AppendEntriesRequest req = new AppendEntriesRequest(term, context.getSelfId(), prevIndex, prevTerm, entries, context.getCommitIndex());
            AppendEntriesResponse resp;
            try {
                resp = context.getTransport().sendAppendEntries(peer, req);
            } catch (Exception e) {
                continue;
            }

            if (resp.getTerm() > context.getCurrentTerm()) {
                context.setCurrentTerm(resp.getTerm());
                context.transitionTo(new FollowerState(context));
                logger.warn("Stepping down due to higher term from %s", peer);
                return true;
            }

            if (resp.isSuccess()) {
                long matchIdx = prevIndex + entries.size();
                context.updateMatchIndex(peer, matchIdx);
                context.updateNextIndex(peer, matchIdx + 1);
                logger.info("Replication to %s advanced to %d", peer, matchIdx);
            } else {
                context.updateNextIndex(peer, Math.max(1, nextIndex - 1));
                logger.warn("Replication to %s failed, decrementing nextIndex to %d", peer, Math.max(1, nextIndex - 1));
            }
        }
        long candidateCommit = context.computeCommitIndex();
        if (candidateCommit > context.getCommitIndex()) {
            Optional<allyouneed.raft.log.LogEntry> entry = context.getLogStorage().get(candidateCommit);
            if (entry.isPresent() && entry.get().getTerm() == term) {
                context.advanceCommitIndex(candidateCommit);
            }
        }
        return false;
    }
}
