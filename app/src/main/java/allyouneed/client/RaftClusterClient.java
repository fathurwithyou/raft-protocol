package allyouneed.client;

import allyouneed.common.ClientRequest;
import allyouneed.common.ClientResponse;
import allyouneed.common.NodeId;
import allyouneed.common.ResultStatus;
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

    public List<NodeId> getKnownTargets() {
        List<NodeId> targets = new ArrayList<>();
        if (lastKnownLeader != null) {
            targets.add(lastKnownLeader);
        }
        targets.addAll(seeds);
        return targets;
    }
}
