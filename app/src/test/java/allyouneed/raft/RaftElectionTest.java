package allyouneed.raft;

import allyouneed.common.ClientResponse;
import allyouneed.common.NodeId;
import allyouneed.common.ResultStatus;
import allyouneed.raft.log.InMemoryLogStorage;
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

class RaftElectionTest {
    private final Duration electionMin = Duration.ofMillis(200);
    private final Duration electionMax = Duration.ofMillis(400);
    private final Duration heartbeat = Duration.ofMillis(50);

    private LocalRaftTransport transport;
    private final Map<NodeId, RaftNode> cluster = new LinkedHashMap<>();
    
    private static final AtomicInteger PORT_GEN = new AtomicInteger(15000);

    @BeforeEach
    void setup() {
        transport = new LocalRaftTransport();
    }

    @AfterEach
    void tearDown() {
        cluster.values().forEach(RaftNode::shutdown);
        cluster.clear();
    }

    @Test
    void testFailoverElection() throws Exception {
        int basePort = PORT_GEN.addAndGet(10);
        setupCluster(3, basePort);

        NodeId firstLeader = awaitLeader();
        assertNotNull(firstLeader, "Cluster should elect a leader initially");
        System.out.println("First Leader: " + firstLeader);

        cluster.get(firstLeader).shutdown();
        cluster.remove(firstLeader);
        System.out.println("Killed Leader: " + firstLeader);

        Thread.sleep(1000);
        
        NodeId secondLeader = awaitLeader();
        assertNotNull(secondLeader, "Cluster should elect a new leader after failover");
        assertNotEquals(firstLeader, secondLeader, "New leader must be different from the dead one");
        System.out.println("Second Leader: " + secondLeader);
        
        RaftNode newLeaderNode = cluster.get(secondLeader);
        ClientResponse resp = newLeaderNode.handleClient(new allyouneed.common.ClientRequest("SET", "a", "b"));
        assertEquals(ResultStatus.SUCCESS, resp.getStatus());
    }

    private void setupCluster(int size, int startPort) {
        List<NodeId> ids = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            ids.add(new NodeId("127.0.0.1", startPort + i));
        }
        for (NodeId id : ids) {
            List<NodeId> peers = new ArrayList<>(ids);
            peers.remove(id);
            RaftNode node = new RaftNode(id, peers, transport, new RaftStateMachine(), new InMemoryLogStorage(), new ElectionTimer(electionMin, electionMax), new HeartbeatScheduler(heartbeat));
            transport.register(id, node);
            cluster.put(id, node);
        }
    }

    private NodeId awaitLeader() throws InterruptedException {
        long deadline = System.currentTimeMillis() + 3000;
        while (System.currentTimeMillis() < deadline) {
            for (var entry : cluster.entrySet()) {
                if (entry.getValue().requestLog().getStatus() == ResultStatus.SUCCESS) {
                    return entry.getKey();
                }
            }
            Thread.sleep(100);
        }
        return null;
    }
}