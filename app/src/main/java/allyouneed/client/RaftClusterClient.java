package allyouneed.client;

import allyouneed.common.ClientRequest;
import allyouneed.common.ClientResponse;
import allyouneed.common.NodeId;
import allyouneed.common.ResultStatus;
import allyouneed.raft.rpc.MembershipChangeRequest;
import allyouneed.raft.rpc.MembershipChangeResponse;
import allyouneed.transport.http.HttpRpcClient;
import allyouneed.util.JsonUtils;
import allyouneed.util.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

public class RaftClusterClient {
    private final List<NodeId> seeds = new ArrayList<>();
    private NodeId lastKnownLeader;
    private final LoggerFactory.Logger logger = LoggerFactory.getLogger(RaftClusterClient.class);
    private static final int MAX_RETRIES = 5;
    private static final long BACKOFF_MS = 200;

    public RaftClusterClient(List<NodeId> seeds) {
        this.seeds.addAll(seeds);
        if (!seeds.isEmpty()) {
            this.lastKnownLeader = seeds.getFirst();
        }
    }

    public Optional<ClientResponse> execute(String command, String key, String value) {
        ClientRequest req = new ClientRequest(command, key, value);
        return sendWithRedirect("/client/execute", JsonUtils.toJson(req));
    }

    public Optional<ClientResponse> requestLog() {
        return sendWithRedirect("/client/request_log", "");
    }

    public Optional<ClientResponse> changeMembership(boolean add, String target) {
        String[] parts = target.split(":");
        if (parts.length != 2) {
            System.out.println("Invalid host:port format");
            return Optional.empty();
        }
        NodeId targetNode = new NodeId(parts[0], Integer.parseInt(parts[1]));
        MembershipChangeRequest.Operation op = add ? MembershipChangeRequest.Operation.ADD : MembershipChangeRequest.Operation.REMOVE;
        NodeId leaderHint = lastKnownLeader != null ? lastKnownLeader : (seeds.isEmpty() ? targetNode : seeds.getFirst());
        MembershipChangeRequest req = new MembershipChangeRequest(0, leaderHint, op, targetNode);
        Optional<MembershipChangeResponse> respOpt = sendMembershipWithRedirect(req);
        respOpt.ifPresent(resp -> {
            if (!resp.isSuccess()) {
                return;
            }
            if (op == MembershipChangeRequest.Operation.ADD && !seeds.contains(targetNode)) {
                seeds.add(targetNode);
            } else if (op == MembershipChangeRequest.Operation.REMOVE) {
                seeds.removeIf(node -> node.equals(targetNode));
                if (lastKnownLeader != null && lastKnownLeader.equals(targetNode)) {
                    lastKnownLeader = seeds.isEmpty() ? null : seeds.getFirst();
                }
            }
        });
        return respOpt.map(resp -> new ClientResponse(
                resp.isSuccess() ? ResultStatus.SUCCESS : ResultStatus.ERROR,
                resp.getMessage(),
                null,
                resp.getLeaderId()
        ));
    }

    private Optional<MembershipChangeResponse> sendMembershipWithRedirect(MembershipChangeRequest request) {
        List<NodeId> targets = new ArrayList<>();
        if (lastKnownLeader != null) {
            targets.add(lastKnownLeader);
        }
        targets.addAll(seeds);

        for (NodeId target : targets) {
            try {
                MembershipChangeResponse resp = postMembership(target, request);
                if (resp.isSuccess()) {
                    lastKnownLeader = target;
                    return Optional.of(resp);
                }
                if (resp.getLeaderId() != null) {
                    lastKnownLeader = resp.getLeaderId();
                    logger.info("Redirected to leader %s:%d for membership", lastKnownLeader.getHost(), lastKnownLeader.getPort());
                    MembershipChangeResponse redirectResp = postMembership(lastKnownLeader, request);
                    if (redirectResp.isSuccess()) {
                        return Optional.of(redirectResp);
                    }
                }
            } catch (Exception ignored) {
            }
        }
        return Optional.empty();
    }

    private Optional<ClientResponse> sendWithRedirect(String path, String payload) {
        for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {
            Optional<ClientResponse> resp = tryOnce(path, payload);
            if (resp.isPresent()) {
                return resp;
            }
            if (attempt < MAX_RETRIES) {
                logger.info("No leader reachable, backing off %d ms (attempt %d/%d)", BACKOFF_MS, attempt, MAX_RETRIES);
                try {
                    Thread.sleep(BACKOFF_MS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        return Optional.empty();
    }

    private Optional<ClientResponse> tryOnce(String path, String payload) {
        List<NodeId> targets = new ArrayList<>();
        if (lastKnownLeader != null) {
            targets.add(lastKnownLeader);
        }
        targets.addAll(seeds);
        for (NodeId target : targets) {
            try {
                ClientResponse resp = post(target, path, payload);
                if (resp.getStatus() == ResultStatus.SUCCESS) {
                    lastKnownLeader = target;
                    return Optional.of(resp);
                }
                if (resp.getStatus() == ResultStatus.REDIRECT && resp.getLeaderId() != null) {
                    lastKnownLeader = resp.getLeaderId();
                    logger.info("Redirected to leader %s:%d", lastKnownLeader.getHost(), lastKnownLeader.getPort());
                    ClientResponse redirectResp = post(lastKnownLeader, path, payload);
                    if (redirectResp.getStatus() == ResultStatus.SUCCESS) {
                        return Optional.of(redirectResp);
                    }
                }
            } catch (Exception ignored) {
                // try next target
            }
        }
        return Optional.empty();
    }

    private ClientResponse post(NodeId target, String path, String payload) {
        HttpRpcClient client = new HttpRpcClient(target.getHost(), target.getPort());
        String body = client.post(path, payload);
        return JsonUtils.fromJson(body, ClientResponse.class);
    }

    private MembershipChangeResponse postMembership(NodeId target, MembershipChangeRequest request) {
        HttpRpcClient client = new HttpRpcClient(target.getHost(), target.getPort());
        String body = client.post("/raft/membership", JsonUtils.toJson(request));
        return JsonUtils.fromJson(body, MembershipChangeResponse.class);
    }

    public List<NodeId> getKnownTargets() {
        List<NodeId> targets = new ArrayList<>();
        if (lastKnownLeader != null) {
            targets.add(lastKnownLeader);
        }
        for (NodeId seed : seeds) {
            if (!targets.contains(seed)) {
                targets.add(seed);
            }
        }
        return targets;
    }
}
