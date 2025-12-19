package allyouneed.raft.rpc;

public class AppendEntriesResponse {
    private long term;
    private boolean success;
    private long matchIndex;

    public AppendEntriesResponse() {
    }

    public AppendEntriesResponse(long term, boolean success, long matchIndex) {
        this.term = term;
        this.success = success;
        this.matchIndex = matchIndex;
    }

    public long getTerm() {
        return term;
    }

    public boolean isSuccess() {
        return success;
    }

    public long getMatchIndex() {
        return matchIndex;
    }
}
