package allyouneed.common;

/**
 * Response wrapper for client operations, including redirect info.
 */
public class ClientResponse {
    private ResultStatus status;
    private String message;
    private Object data;
    private NodeId leaderId;

    public ClientResponse() {
    }

    public ClientResponse(ResultStatus status, String message, Object data, NodeId leaderId) {
        this.status = status;
        this.message = message;
        this.data = data;
        this.leaderId = leaderId;
    }

    public ResultStatus getStatus() {
        return status;
    }

    public String getMessage() {
        return message;
    }

    public Object getData() {
        return data;
    }

    public NodeId getLeaderId() {
        return leaderId;
    }
}
