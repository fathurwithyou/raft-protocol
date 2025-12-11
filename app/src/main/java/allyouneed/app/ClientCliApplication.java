package allyouneed.app;

import allyouneed.client.RaftClusterClient;
import allyouneed.common.ClientResponse;
import allyouneed.common.NodeId;
import allyouneed.common.ResultStatus;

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
        System.out.println("Connected to seeds: " + seeds);
        System.out.println("Commands: ping | get <k> | set <k> <v> | append <k> <v> | strlen <k> | del <k> | request_log | add_member <host:port> | remove_member <host:port> | quit");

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
                case "add_member":
                    respOpt = client.changeMembership(true, tokens[1]);
                    break;
                case "remove_member":
                    respOpt = client.changeMembership(false, tokens[1]);
                    break;
                default:
                    System.out.println("Unknown command");
                    return;
            }
            if (respOpt.isEmpty()) {
                System.out.println("Cluster unreachable. Tried nodes: " + client.getKnownTargets());
                return;
            }
            ClientResponse resp = respOpt.get();
            if (resp.getStatus() == ResultStatus.REDIRECT && resp.getLeaderId() != null) {
                System.out.printf("Leader saat ini ada di %s:%d%n", resp.getLeaderId().getHost(), resp.getLeaderId().getPort());
            }
            System.out.printf("[%s] %s\n", resp.getStatus(), resp.getData());
        } catch (Exception e) {
            System.out.println("Error: " + e.getMessage());
        }
    }

    private static NodeId parseNode(String addr) {
        String[] parts = addr.split(":");
        return new NodeId(parts[0], Integer.parseInt(parts[1]));
    }
}
