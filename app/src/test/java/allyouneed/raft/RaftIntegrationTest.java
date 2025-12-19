package allyouneed.raft;

import allyouneed.common.ClientRequest;
import allyouneed.common.ClientResponse;
import allyouneed.common.NodeId;
import allyouneed.common.ResultStatus;
import allyouneed.raft.log.InMemoryLogStorage;
import allyouneed.raft.log.LogEntry;
import allyouneed.raft.timer.ElectionTimer;
import allyouneed.raft.timer.HeartbeatScheduler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class RaftIntegrationTest {
    private final Duration electionMin = Duration.ofMillis(80);
    private final Duration electionMax = Duration.ofMillis(160);
    private final Duration heartbeat = Duration.ofMillis(40);

    private Map<NodeId, RaftNode> cluster = new LinkedHashMap<>();

    @AfterEach
    void tearDown() {
        cluster.values().forEach(RaftNode::shutdown);
    }

    @Test
    void electsLeaderAndReplicatesCommand() throws Exception {
        cluster = startCluster(3);
        NodeId leaderId = awaitLeader(cluster);
        RaftNode leader = cluster.get(leaderId);

        ClientResponse resp = leader.handleClient(new ClientRequest("SET", "x", "1"));
        assertEquals(ResultStatus.SUCCESS, resp.getStatus(), "leader should accept client write");

        waitForValue(cluster, "x", "1");
    }

    @Test
    void conflictingLogIsOverwrittenByLeader() throws Exception {
        cluster = startCluster(3);
        NodeId leaderId = awaitLeader(cluster);
        List<NodeId> followers = new ArrayList<>(cluster.keySet());
        followers.remove(leaderId);

        // Inject a conflicting entry on one follower to force overwrite on replication.
        NodeId conflictedFollowerId = followers.getFirst();
        RaftNode conflictedFollower = cluster.get(conflictedFollowerId);
        conflictedFollower.getLogStorage().append(new LogEntry(1, 99, LogEntry.Type.NORMAL, "stale".getBytes()));

        RaftNode leader = cluster.get(leaderId);
        ClientResponse resp = leader.handleClient(new ClientRequest("SET", "y", "from-leader"));
        assertEquals(ResultStatus.SUCCESS, resp.getStatus());

        waitForValue(cluster, "y", "from-leader");
        long followerLastTerm = conflictedFollower.getLogStorage().lastTerm();
        long leaderLastTerm = leader.getLogStorage().lastTerm();
        assertEquals(leaderLastTerm, followerLastTerm, "conflicting log must be overwritten to leader term");
    }

    @Test
    void commitIndexAdvancesWithSequentialCommands() throws Exception {
        cluster = startCluster(3);
        NodeId leaderId = awaitLeader(cluster);
        RaftNode leader = cluster.get(leaderId);

        ClientResponse resp1 = leader.handleClient(new ClientRequest("SET", "z", "v1"));
        ClientResponse resp2 = leader.handleClient(new ClientRequest("APPEND", "z", "-v2"));
        assertEquals(ResultStatus.SUCCESS, resp1.getStatus());
        assertEquals(ResultStatus.SUCCESS, resp2.getStatus());

        waitForCommitOnAll(cluster, 2);
        waitForValue(cluster, "z", "v1-v2");
    }

    private Map<NodeId, RaftNode> startCluster(int size) {
        LocalRaftTransport transport = new LocalRaftTransport();
        Map<NodeId, RaftNode> nodes = new LinkedHashMap<>();
        List<NodeId> ids = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            ids.add(new NodeId("127.0.0.1", 8000 + i));
        }
        for (NodeId id : ids) {
            List<NodeId> peers = ids.stream().filter(other -> !other.equals(id)).toList();
            RaftNode node = new RaftNode(
                    id,
                    peers,
                    transport,
                    new RaftStateMachine(),
                    new InMemoryLogStorage(),
                    new ElectionTimer(electionMin, electionMax),
                    new HeartbeatScheduler(heartbeat)
            );
            transport.register(id, node);
            nodes.put(id, node);
        }
        return nodes;
    }

    private NodeId awaitLeader(Map<NodeId, RaftNode> nodes) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            for (var entry : nodes.entrySet()) {
                ClientResponse resp = entry.getValue().handleClient(new ClientRequest("PING", "", ""));
                if (resp.getStatus() == ResultStatus.SUCCESS) {
                    return entry.getKey();
                }
            }
            Thread.sleep(50);
        }
        fail("No leader elected within timeout");
        return null;
    }

    private void waitForValue(Map<NodeId, RaftNode> nodes, String key, String expected) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            boolean allMatch = nodes.values().stream()
                    .map(node -> ((RaftStateMachine) node.getStateMachine()).getStore().get(key))
                    .allMatch(val -> Objects.equals(expected, val));
            if (allMatch) {
                return;
            }
            Thread.sleep(30);
        }
        fail("Value " + expected + " was not replicated to all nodes");
    }

    private void waitForCommitOnAll(Map<NodeId, RaftNode> nodes, long expectedCommit) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            boolean allCommitted = nodes.values().stream()
                    .map(RaftNode::getCommitIndex)
                    .allMatch(idx -> idx >= expectedCommit);
            if (allCommitted) {
                return;
            }
            Thread.sleep(30);
        }
        fail("Commit index did not reach " + expectedCommit);
    }
}
