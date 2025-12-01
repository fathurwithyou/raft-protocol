package allyouneed.app;

import allyouneed.common.NodeId;
import allyouneed.raft.RaftNode;
import allyouneed.transport.http.HttpRaftTransport;
import allyouneed.transport.http.HttpRpcServer;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

public class NodeApplication {
    public static void main(String[] args) {
        if (args.length < 2) {
            System.err.println("Usage: NodeApplication <host> <port> [peerHost:peerPort,...] [dataDir]");
            System.exit(1);
        }
        String host = args[0];
        int port = Integer.parseInt(args[1]);
        List<NodeId> peers = List.of();
        if (args.length >= 3 && !args[2].isBlank()) {
            peers = Arrays.stream(args[2].split(","))
                    .map(NodeApplication::parseNodeId)
                    .filter(id -> !(id.getHost().equals(host) && id.getPort() == port))
                    .collect(Collectors.toList());
        }

        // Optional data directory for persistence
        Path dataDir = args.length >= 4 ? Paths.get(args[3]) : Paths.get("data", "node-" + port);

        NodeId self = new NodeId(host, port);
        HttpRaftTransport transport = new HttpRaftTransport(host, port);
        RaftNode node = RaftNode.withFilePersistence(self, peers, transport, dataDir);
        HttpRpcServer server = new HttpRpcServer(port, node);
        server.start();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.stop();
            node.shutdown();
        }));

        System.out.printf("Raft node started at %s:%d with peers %s%n", host, port, peers);
    }

    private static NodeId parseNodeId(String text) {
        String[] parts = text.split(":");
        return new NodeId(parts[0], Integer.parseInt(parts[1]));
    }
}
