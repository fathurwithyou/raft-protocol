package allyouneed.transport.http;

import allyouneed.common.ClientRequest;
import allyouneed.common.ClientResponse;
import allyouneed.raft.RaftNode;
import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.AppendEntriesResponse;
import allyouneed.raft.rpc.MembershipChangeRequest;
import allyouneed.raft.rpc.MembershipChangeResponse;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.raft.rpc.RequestVoteResponse;
import allyouneed.transport.RpcServer;
import allyouneed.util.JsonUtils;
import allyouneed.util.LoggerFactory;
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
    private final LoggerFactory.Logger logger = LoggerFactory.getLogger(HttpRpcServer.class);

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
                logger.info("Received AppendEntries term=%d leader=%s prevIndex=%d entries=%d", req.getTerm(), req.getLeaderId(), req.getPrevLogIndex(), req.getEntries().size());
                return JsonUtils.toJson(resp);
            }));
            server.createContext("/raft/requestVote", new JsonHandler(RequestVoteRequest.class, body -> {
                RequestVoteRequest req = JsonUtils.fromJson(body, RequestVoteRequest.class);
                RequestVoteResponse resp = raftNode.requestVote(req);
                logger.info("Received RequestVote term=%d candidate=%s lastIndex=%d", req.getTerm(), req.getCandidateId(), req.getLastLogIndex());
                return JsonUtils.toJson(resp);
            }));
            server.createContext("/raft/membership", new JsonHandler(MembershipChangeRequest.class, body -> {
                MembershipChangeRequest req = JsonUtils.fromJson(body, MembershipChangeRequest.class);
                MembershipChangeResponse resp = raftNode.handleMembershipChange(req);
                logger.info("Received membership change op=%s target=%s", req.getOperation(), req.getTarget());
                return JsonUtils.toJson(resp);
            }));
            server.createContext("/client/execute", new JsonHandler(ClientRequest.class, body -> {
                ClientRequest req = JsonUtils.fromJson(body, ClientRequest.class);
                ClientResponse resp = raftNode.handleClient(req);
                logger.info("Client command %s key=%s", req.getCommand(), req.getKey());
                return JsonUtils.toJson(resp);
            }));
            server.createContext("/client/request_log", new JsonHandler(Void.class, body -> {
                ClientResponse resp = raftNode.requestLog();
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

    private class JsonHandler implements HttpHandler {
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
            logger.info("Responded %s length=%d", exchange.getRequestURI().getPath(), bytes.length);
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
