package allyouneed.raft.rpc;

public class RequestVoteResponse {
    private final long term;
    private final boolean voteGranted;
    private final String reason;

    public RequestVoteResponse(long term, boolean voteGranted, String reason) {
        this.term = term;
        this.voteGranted = voteGranted;
        this.reason = reason;
    }

    public long getTerm() {
        return term;
    }

    public boolean isVoteGranted() {
        return voteGranted;
    }

    public String getReason() {
        return reason;
    }
}
