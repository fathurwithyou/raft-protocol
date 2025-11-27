package allyouneed.common;

import java.util.Objects;

/**
 * Identifier for a Raft node (host + port).
 */
public class NodeId {
    private String host;
    private int port;

    public NodeId() {
    }

    public NodeId(String host, int port) {
        this.host = Objects.requireNonNull(host, "host");
        this.port = port;
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof NodeId)) return false;
        NodeId nodeId = (NodeId) o;
        return port == nodeId.port && host.equals(nodeId.host);
    }

    @Override
    public int hashCode() {
        return Objects.hash(host, port);
    }

    @Override
    public String toString() {
        return host + ":" + port;
    }
}
