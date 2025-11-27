package allyouneed.client;

import allyouneed.common.ClientRequest;
import allyouneed.common.ClientResponse;
import allyouneed.common.NodeId;
import allyouneed.common.ResultStatus;
import allyouneed.transport.http.HttpRpcClient;
import allyouneed.util.JsonUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

public class RaftClusterClient {
    private final List<NodeId> seeds = new ArrayList<>();
    private NodeId lastKnownLeader;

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
                    // retry once with redirected leader
                    ClientResponse redirectResp = post(lastKnownLeader, path, payload);
                    if (redirectResp.getStatus() == ResultStatus.SUCCESS) {
                        return Optional.of(redirectResp);
                    }
                }
            } catch (Exception ignored) {
                // try next seed
            }
        }
        return Optional.empty();
    }

    private ClientResponse post(NodeId target, String path, String payload) {
        HttpRpcClient client = new HttpRpcClient(target.getHost(), target.getPort());
        String body = client.post(path, payload);
        return JsonUtils.fromJson(body, ClientResponse.class);
    }
}
