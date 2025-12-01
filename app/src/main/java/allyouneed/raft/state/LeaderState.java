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
    private static final LoggerFactory.Logger logger = LoggerFactory.getLogger(LeaderState.class);
    private final RaftContext context;

    public LeaderState(RaftContext context) {
        this.context = context;
    }

    @Override
    public void onEnter() {
        context.setLeaderId(context.getSelfId());
        context.initializeLeaderState(context.lastLogIndex());
        logger.info("[%s] Transitioned to LEADER (term=%d, peers=%d)", 
                context.getSelfId(), context.getCurrentTerm(), context.getPeers().size());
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
        long term = context.getCurrentTerm();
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
                return;
            }

            if (resp.isSuccess()) {
                long matchIdx = prevIndex + entries.size();
                context.updateMatchIndex(peer, matchIdx);
                context.updateNextIndex(peer, matchIdx + 1);
                long candidateCommit = context.computeCommitIndex();
                if (candidateCommit > context.getCommitIndex()) {
                    Optional<allyouneed.raft.log.LogEntry> entry = context.getLogStorage().get(candidateCommit);
                    if (entry.isPresent() && entry.get().getTerm() == term) {
                        logger.debug("[%s] Advancing commit index from %d to %d", 
                                context.getSelfId(), context.getCommitIndex(), candidateCommit);
                        context.advanceCommitIndex(candidateCommit);
                    }
                }
            } else {
                context.updateNextIndex(peer, Math.max(1, nextIndex - 1));
            }
        }
    }
}
