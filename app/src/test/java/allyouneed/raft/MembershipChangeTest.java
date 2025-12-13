package allyouneed.raft;

import allyouneed.common.NodeId;
import allyouneed.common.ResultStatus;
import allyouneed.common.ClientResponse;
import allyouneed.raft.log.InMemoryLogStorage;
import allyouneed.raft.log.LogEntry;
import allyouneed.raft.rpc.MembershipChangeRequest;
import allyouneed.raft.rpc.MembershipChangeResponse;
import allyouneed.raft.timer.ElectionTimer;
import allyouneed.raft.timer.HeartbeatScheduler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class MembershipChangeTest {
    private final Duration electionMin = Duration.ofMillis(200);
    private final Duration electionMax = Duration.ofMillis(400);
    private final Duration heartbeat = Duration.ofMillis(50);

    private LocalRaftTransport transport;
    private final Map<NodeId, RaftNode> cluster = new LinkedHashMap<>();

    private static final AtomicInteger GLOBAL_PORT = new AtomicInteger(50000);

    @BeforeEach
    void setup() {
        System.setProperty("raft.test.mode", "true");
        transport = new LocalRaftTransport();
    }

    @AfterEach
    void tearDown() {
        cluster.values().forEach(RaftNode::shutdown);
        cluster.clear();
        System.clearProperty("raft.test.mode");
    }

    @Test
    void leaderStepsDownAfterRemovingSelf() throws Exception {
        int basePort = GLOBAL_PORT.addAndGet(100);
        
        setupCluster(1, basePort);
        NodeId leaderId = awaitLeader();
        RaftNode leader = cluster.get(leaderId);

        MembershipChangeRequest req = new MembershipChangeRequest(
                leader.getLogStorage().lastTerm(),
                leaderId,
                MembershipChangeRequest.Operation.REMOVE,
                leaderId
        );

        MembershipChangeResponse resp = leader.handleMembershipChange(req);
        assertTrue(resp.isSuccess(), "Leader should accept its own removal");

        long deadline = System.currentTimeMillis() + 2000;
        boolean isStillLeader = true;
        
        while (System.currentTimeMillis() < deadline) {
            ClientResponse check = leader.requestLog();
            if (check.getStatus() != ResultStatus.SUCCESS) {
                isStillLeader = false;
                break;
            }
            Thread.sleep(50);
        }

        assertFalse(isStillLeader, "Node should no longer be leader after removing itself");
    }

    @Test
    void addMemberReplicatesLogWithoutResetting() throws Exception {
        int basePort = GLOBAL_PORT.addAndGet(100);
        setupCluster(1, basePort);
        NodeId leaderId = awaitLeader();
        RaftNode leader = cluster.get(leaderId);

        for (int i = 0; i < 50; i++) {
            byte[] command = RaftStateMachine.encode("SET", "k" + i, "v" + i);
            leader.getLogStorage().append(new LogEntry(i + 1, 1, LogEntry.Type.NORMAL, command));
        }
        leader.appendEntries(new allyouneed.raft.rpc.AppendEntriesRequest(1, leaderId, 0, 0, List.of(), leader.getLogStorage().lastIndex()));

        NodeId newNodeId = new NodeId("127.0.0.1", basePort + 50);
        List<NodeId> newPeers = new ArrayList<>();
        newPeers.add(leaderId);
        
        RaftNode newNode = createNode(newNodeId, newPeers);
        cluster.put(newNodeId, newNode);

        MembershipChangeRequest req = new MembershipChangeRequest(
                leader.getLogStorage().lastTerm(),
                leaderId,
                MembershipChangeRequest.Operation.ADD,
                newNodeId
        );

        MembershipChangeResponse resp = leader.handleMembershipChange(req);
        assertTrue(resp.isSuccess(), "Membership change should succeed");

        long deadline = System.currentTimeMillis() + 3000;
        boolean replicated = false;
        
        while (System.currentTimeMillis() < deadline) {
            if (newNode.getLogStorage().lastIndex() >= 50) {
                replicated = true;
                break;
            }
            Thread.sleep(50);
        }

        assertTrue(replicated, "New node should receive logs quickly (index >= 50)");
    }

    private void setupCluster(int size, int startPort) {
        List<NodeId> ids = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            ids.add(new NodeId("127.0.0.1", startPort + i));
        }
        for (NodeId id : ids) {
            List<NodeId> peers = new ArrayList<>(ids);
            peers.remove(id);
            cluster.put(id, createNode(id, peers));
        }
    }

    private RaftNode createNode(NodeId id, List<NodeId> peers) {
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
        return node;
    }

    private NodeId awaitLeader() throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            for (var entry : cluster.entrySet()) {
                ClientResponse resp = entry.getValue().requestLog();
                if (resp.getStatus() == ResultStatus.SUCCESS) {
                    return entry.getKey();
                }
            }
            Thread.sleep(50);
        }
        return cluster.keySet().iterator().next();
    }
}