package allyouneed.raft.rpc;

public class MembershipChangeResponse {
    private long term;
    private boolean success;
    private String message;
    private allyouneed.common.NodeId leaderId;

    public MembershipChangeResponse() {
    }

    public MembershipChangeResponse(long term, boolean success, String message) {
        this(term, success, message, null);
    }

    public MembershipChangeResponse(long term, boolean success, String message, allyouneed.common.NodeId leaderId) {
        this.term = term;
        this.success = success;
        this.message = message;
        this.leaderId = leaderId;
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

    public allyouneed.common.NodeId getLeaderId() {
        return leaderId;
    }
}
