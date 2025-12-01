package allyouneed.transport.http;

import allyouneed.common.ClientRequest;
import allyouneed.common.ClientResponse;
import allyouneed.raft.RaftNode;
import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.AppendEntriesResponse;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.raft.rpc.RequestVoteResponse;
import allyouneed.transport.RpcServer;
import allyouneed.util.JsonUtils;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

public class HttpRpcServer implements RpcServer {
    private final int port;
    private final RaftNode raftNode;
    private HttpServer server;

    public HttpRpcServer(int port, RaftNode raftNode) {
        this.port = port;
        this.raftNode = raftNode;
    }

    @Override
    public void start() {
        try {
            server = HttpServer.create(new InetSocketAddress(port), 0);
            server.createContext("/raft/appendEntries", new JsonHandler(AppendEntriesRequest.class, body -> {
                AppendEntriesRequest req = JsonUtils.fromJson(body, AppendEntriesRequest.class);
                AppendEntriesResponse resp = raftNode.appendEntries(req);
                return JsonUtils.toJson(resp);
            }));
            server.createContext("/raft/requestVote", new JsonHandler(RequestVoteRequest.class, body -> {
                RequestVoteRequest req = JsonUtils.fromJson(body, RequestVoteRequest.class);
                RequestVoteResponse resp = raftNode.requestVote(req);
                return JsonUtils.toJson(resp);
            }));
            server.createContext("/client/execute", new JsonHandler(ClientRequest.class, body -> {
                ClientRequest req = JsonUtils.fromJson(body, ClientRequest.class);
                ClientResponse resp = raftNode.handleClient(req);
                return JsonUtils.toJson(resp);
            }));
            server.createContext("/client/request_log", new JsonHandler(Void.class, body -> {
                ClientResponse resp = raftNode.requestLog();
                return JsonUtils.toJson(resp);
            }));
            server.createContext("/raft/membership", new JsonHandler(allyouneed.raft.MembershipChange.class, body -> {
                allyouneed.raft.MembershipChange change = JsonUtils.fromJson(body, allyouneed.raft.MembershipChange.class);
                ClientResponse resp = raftNode.handleMembershipChange(change);
                return JsonUtils.toJson(resp);
            }));
            server.start();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void stop() {
        if (server != null) {
            server.stop(0);
        }
    }

    private static class JsonHandler implements HttpHandler {
        private final Class<?> type;
        private final BodyHandler handler;

        JsonHandler(Class<?> type, BodyHandler handler) {
            this.type = type;
            this.handler = handler;
        }

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            String response = handler.handle(body);
            byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(bytes);
            }
        }
    }

    @FunctionalInterface
    private interface BodyHandler {
        String handle(String body);
    }
}
