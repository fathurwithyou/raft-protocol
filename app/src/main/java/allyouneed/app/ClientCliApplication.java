package allyouneed.app;

import allyouneed.client.RaftClusterClient;
import allyouneed.common.ClientResponse;
import allyouneed.common.NodeId;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

public class ClientCliApplication {
    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("Usage: ClientCliApplication <seedHost:seedPort,...>");
            System.exit(1);
        }
        List<NodeId> seeds = Arrays.stream(args[0].split(","))
                .map(ClientCliApplication::parseNode)
                .collect(Collectors.toList());
        RaftClusterClient client = new RaftClusterClient(seeds);
        System.out.println("╔════════════════════════════════════════════════════════════╗");
        System.out.println("║         Raft Cluster Client - Connected                    ║");
        System.out.println("╚════════════════════════════════════════════════════════════╝");
        System.out.println("Seeds: " + seeds);
        System.out.println();
        System.out.println("Available Commands:");
        System.out.println("  ping                    - Check cluster health");
        System.out.println("  get <key>               - Get value for key");
        System.out.println("  set <key> <value>       - Set key to value");
        System.out.println("  append <key> <value>    - Append value to key");
        System.out.println("  strlen <key>            - Get length of value");
        System.out.println("  del <key>               - Delete key");
        System.out.println("  request_log             - View replication log");
        System.out.println("  quit / exit             - Exit client");
        System.out.println();

        BufferedReader reader = new BufferedReader(new InputStreamReader(System.in));
        while (true) {
            System.out.print("> ");
            String line = reader.readLine();
            if (line == null) break;
            if (line.isBlank()) continue;
            String[] tokens = line.trim().split("\\s+", 3);
            String cmd = tokens[0].toLowerCase();
            if (cmd.equals("quit") || cmd.equals("exit")) {
                break;
            }
            handleCommand(client, tokens);
        }
    }

    private static void handleCommand(RaftClusterClient client, String[] tokens) {
        String cmd = tokens[0].toLowerCase();
        Optional<ClientResponse> respOpt;
        try {
            switch (cmd) {
                case "ping":
                    respOpt = client.execute("PING", "", "");
                    break;
                case "get":
                    respOpt = client.execute("GET", tokens[1], "");
                    break;
                case "set":
                    respOpt = client.execute("SET", tokens[1], tokens.length > 2 ? tokens[2] : "");
                    break;
                case "append":
                    respOpt = client.execute("APPEND", tokens[1], tokens.length > 2 ? tokens[2] : "");
                    break;
                case "strlen":
                    respOpt = client.execute("STRLEN", tokens[1], "");
                    break;
                case "del":
                    respOpt = client.execute("DEL", tokens[1], "");
                    break;
                case "request_log":
                    respOpt = client.requestLog();
                    break;
                default:
                    System.out.println("Unknown command");
                    return;
            }
            if (respOpt.isEmpty()) {
                System.out.println("❌ No response from cluster - all nodes appear to be down");
                System.out.println("   Please check that at least one node is running and accessible");
                return;
            }
            ClientResponse resp = respOpt.get();
            
            switch (resp.getStatus()) {
                case SUCCESS:
                    System.out.printf("✓ %s\n", formatResult(resp.getData()));
                    if (resp.getLeaderId() != null) {
                        System.out.printf("  (from leader: %s)\n", resp.getLeaderId());
                    }
                    break;
                case REDIRECT:
                    System.out.printf("↻ Redirected - current leader is: %s\n", resp.getLeaderId());
                    System.out.printf("  (The client automatically retries with the leader)\n");
                    break;
                case TIMEOUT:
                    System.out.printf("⏱ Timeout - operation took too long to commit\n");
                    System.out.printf("  Leader: %s may be waiting for quorum\n", resp.getLeaderId());
                    break;
                case ERROR:
                    System.out.printf("❌ Error: %s\n", resp.getMessage());
                    break;
                default:
                    System.out.printf("[%s] %s\n", resp.getStatus(), resp.getData());
            }
        } catch (Exception e) {
            System.out.println("❌ Error: " + e.getMessage());
            e.printStackTrace();
        }
    }

    private static NodeId parseNode(String addr) {
        String[] parts = addr.split(":");
        return new NodeId(parts[0], Integer.parseInt(parts[1]));
    }

    private static String formatResult(Object data) {
        if (data == null) {
            return "(nil)";
        }
        if (data instanceof List<?>) {
            List<?> list = (List<?>) data;
            if (list.isEmpty()) {
                return "[]";
            }
            StringBuilder sb = new StringBuilder("[\n");
            for (Object item : list) {
                sb.append("    ").append(item).append("\n");
            }
            sb.append("  ]");
            return sb.toString();
        }
        return data.toString();
    }
}
