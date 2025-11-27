package allyouneed.common;

/**
 * Client request for KV operations through the leader.
 */
public class ClientRequest {
    private String command;
    private String key;
    private String value;

    public ClientRequest() {
    }

    public ClientRequest(String command, String key, String value) {
        this.command = command;
        this.key = key;
        this.value = value;
    }

    public String getCommand() {
        return command;
    }

    public String getKey() {
        return key;
    }

    public String getValue() {
        return value;
    }
}
