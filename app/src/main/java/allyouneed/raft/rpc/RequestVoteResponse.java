package allyouneed.raft.rpc;

public class RequestVoteResponse {
    private long term;
    private boolean voteGranted;
    private String reason;

    public RequestVoteResponse() {
    }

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
