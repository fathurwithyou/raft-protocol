package allyouneed.raft.rpc;

public class MembershipChangeResponse {
    private final long term;
    private final boolean success;
    private final String message;

    public MembershipChangeResponse(long term, boolean success, String message) {
        this.term = term;
        this.success = success;
        this.message = message;
    }

    public long getTerm() {
        return term;
    }

    public boolean isSuccess() {
        return success;
    }

    public String getMessage() {
        return message;
    }
}
