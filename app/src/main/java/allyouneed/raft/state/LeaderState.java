package allyouneed.raft.state;

import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.AppendEntriesResponse;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.raft.rpc.RequestVoteResponse;
import allyouneed.util.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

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
        context.ensureLeaderStateMaps(context.lastLogIndex());
        context.getHeartbeatScheduler().start(this::sendHeartbeats);
        logger.info("Became leader term=%d peers=%s", context.getCurrentTerm(), context.getPeers());
    }

    @Override
    public void onExit() {
        context.getHeartbeatScheduler().stop();
    }

    @Override
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        if (request.getTerm() > context.getCurrentTerm()) {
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
        return new RequestVoteResponse(context.getCurrentTerm(), false, "already leader");
    }

    @Override
    public void onElectionTimeout() {
    }

    private void sendHeartbeats() {
        replicateRound(context.getCurrentTerm());
    }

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
                    
                    for (int i = 0; i < 3; i++) {
                        notifyFollowersOfCommit();
                        try { Thread.sleep(10); } catch (InterruptedException ignored) {}
                    }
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

    private boolean replicateRound(long term) {
        Map<allyouneed.common.NodeId, Long> nextSnapshot = context.getNextIndexSnapshot();
        AtomicBoolean steppedDown = new AtomicBoolean(false);

        nextSnapshot.entrySet().parallelStream().forEach(peerEntry -> {
            if (steppedDown.get()) return;

            var peer = peerEntry.getKey();
            long nextIndex = peerEntry.getValue();
            long prevIndex = Math.max(0, nextIndex - 1);
            long prevTerm = 0;
            if (prevIndex > 0) {
                Optional<allyouneed.raft.log.LogEntry> prev = context.getLogStorage().get(prevIndex);
                prevTerm = prev.map(allyouneed.raft.log.LogEntry::getTerm).orElse(0L);
            }
            List<allyouneed.raft.log.LogEntry> entries = context.getLogStorage().sliceFrom(nextIndex);
            
            if (entries.size() > 100) {
                entries = entries.subList(0, 100);
            }

            AppendEntriesRequest req = new AppendEntriesRequest(term, context.getSelfId(), prevIndex, prevTerm, entries, context.getCommitIndex());
            AppendEntriesResponse resp;
            try {
                resp = context.getTransport().sendAppendEntries(peer, req);
            } catch (Exception e) {
                return;
            }

            if (resp.getTerm() > context.getCurrentTerm()) {
                context.setCurrentTerm(resp.getTerm());
                context.transitionTo(new FollowerState(context));
                logger.warn("Stepping down due to higher term from %s", peer);
                steppedDown.set(true);
                return;
            }

            if (resp.isSuccess()) {
                // Per Raft paper: use the matchIndex reported by follower, not calculated by leader
                // This ensures accuracy even in edge cases
                long followerMatchIndex = resp.getMatchIndex();
                context.updateMatchIndex(peer, followerMatchIndex);
                context.updateNextIndex(peer, followerMatchIndex + 1);
            } else {
                context.updateNextIndex(peer, Math.max(1, nextIndex - 1));
            }
        });

        if (steppedDown.get()) {
            return true;
        }

        // Compute new commit index - only entries from current term can be committed by counting replicas
        long candidateCommit = context.computeCommitIndex(term);
        if (candidateCommit > context.getCommitIndex()) {
            context.advanceCommitIndex(candidateCommit);
            notifyFollowersOfCommit();
        }
        return false;
    }

    private void notifyFollowersOfCommit() {
        AppendEntriesRequest req = new AppendEntriesRequest(
                context.getCurrentTerm(),
                context.getSelfId(),
                context.lastLogIndex(),
                context.lastLogTerm(),
                java.util.Collections.emptyList(),
                context.getCommitIndex()
        );
        context.getPeers().parallelStream().forEach(peer -> {
            try {
                context.getTransport().sendAppendEntries(peer, req);
            } catch (Exception ignored) {}
        });
    }
}