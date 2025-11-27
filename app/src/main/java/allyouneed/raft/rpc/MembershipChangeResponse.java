package allyouneed.raft.rpc;

public class MembershipChangeResponse {
    private long term;
    private boolean success;
    private String message;

    public MembershipChangeResponse() {
    }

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
