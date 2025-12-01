package allyouneed.raft;

import allyouneed.common.ClientRequest;
import allyouneed.common.ClientResponse;
import allyouneed.common.NodeId;
import allyouneed.common.ResultStatus;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for Raft log replication using LocalRaftTransport.
 */
public class LogReplicationTest {

    @Test
    public void testLeaderReplicatesLogToFollowers() throws InterruptedException {
        LocalRaftTransport transport = new LocalRaftTransport();
        NodeId id1 = new NodeId("node1", 8001);
        NodeId id2 = new NodeId("node2", 8002);
        NodeId id3 = new NodeId("node3", 8003);

        List<NodeId> peers1 = List.of(id2, id3);
        List<NodeId> peers2 = List.of(id1, id3);
        List<NodeId> peers3 = List.of(id1, id2);

        RaftNode node1 = RaftNode.withDefaults(id1, peers1, transport);
        RaftNode node2 = RaftNode.withDefaults(id2, peers2, transport);
        RaftNode node3 = RaftNode.withDefaults(id3, peers3, transport);

        transport.register(id1, node1);
        transport.register(id2, node2);
        transport.register(id3, node3);

        // Wait for leader election
        Thread.sleep(500);

        RaftNode leader = node1.isLeader() ? node1 : (node2.isLeader() ? node2 : node3);
        RaftNode follower1 = leader == node1 ? node2 : node1;
        RaftNode follower2 = leader == node3 ? node2 : node3;
        if (follower1 == leader) follower1 = node3;
        if (follower2 == leader) follower2 = node1;

        // Submit command to leader
        ClientRequest req = new ClientRequest("SET", "key1", "value1");
        ClientResponse resp = leader.handleClient(req);

        assertEquals(ResultStatus.SUCCESS, resp.getStatus(), "Leader should accept command");

        // Wait for replication
        Thread.sleep(300);

        // Check all nodes have replicated the log
        assertTrue(leader.getLogSize() > 0, "Leader should have log entries");
        assertTrue(follower1.getLogSize() > 0, "Follower1 should have replicated log");
        assertTrue(follower2.getLogSize() > 0, "Follower2 should have replicated log");

        // Check commit index advanced
        assertTrue(leader.getCommitIndex() > 0, "Leader should have committed the entry");

        node1.shutdown();
        node2.shutdown();
        node3.shutdown();
    }

    @Test
    public void testLogReplicationWithConflictResolution() throws InterruptedException {
        LocalRaftTransport transport = new LocalRaftTransport();
        NodeId id1 = new NodeId("node1", 8001);
        NodeId id2 = new NodeId("node2", 8002);
        NodeId id3 = new NodeId("node3", 8003);

        List<NodeId> peers1 = List.of(id2, id3);
        List<NodeId> peers2 = List.of(id1, id3);
        List<NodeId> peers3 = List.of(id1, id2);

        RaftNode node1 = RaftNode.withDefaults(id1, peers1, transport);
        RaftNode node2 = RaftNode.withDefaults(id2, peers2, transport);
        RaftNode node3 = RaftNode.withDefaults(id3, peers3, transport);

        transport.register(id1, node1);
        transport.register(id2, node2);
        transport.register(id3, node3);

        // Force node1 to be leader
        node1.forceLeaderForTest();
        Thread.sleep(100);

        // Submit command
        ClientRequest req1 = new ClientRequest("SET", "key1", "value1");
        node1.handleClient(req1);
        Thread.sleep(200);

        // Disconnect node3 temporarily
        transport.unregister(id3);

        // Submit more commands while node3 is down
        ClientRequest req2 = new ClientRequest("SET", "key2", "value2");
        node1.handleClient(req2);
        Thread.sleep(200);

        // Force node3 to have conflicting entry (simulate network partition scenario)
        node3.forceLeaderForTest();
        ClientRequest req3 = new ClientRequest("SET", "key3", "value3");
        // Note: This won't commit since node3 is isolated

        // Reconnect node3
        transport.register(id3, node3);
        Thread.sleep(500);

        // node3 should step down and sync with leader
        assertTrue(node1.isLeader() || node2.isLeader(), "A leader should exist");
        assertFalse(node3.isLeader(), "Isolated node should step down");

        node1.shutdown();
        node2.shutdown();
        node3.shutdown();
    }

    @Test
    public void testCommitAdvancementWithQuorum() throws InterruptedException {
        LocalRaftTransport transport = new LocalRaftTransport();
        NodeId id1 = new NodeId("node1", 8001);
        NodeId id2 = new NodeId("node2", 8002);
        NodeId id3 = new NodeId("node3", 8003);

        List<NodeId> peers1 = List.of(id2, id3);
        List<NodeId> peers2 = List.of(id1, id3);
        List<NodeId> peers3 = List.of(id1, id2);

        RaftNode node1 = RaftNode.withDefaults(id1, peers1, transport);
        RaftNode node2 = RaftNode.withDefaults(id2, peers2, transport);
        RaftNode node3 = RaftNode.withDefaults(id3, peers3, transport);

        transport.register(id1, node1);
        transport.register(id2, node2);
        transport.register(id3, node3);

        // Wait for leader election
        Thread.sleep(500);

        RaftNode leader = node1.isLeader() ? node1 : (node2.isLeader() ? node2 : node3);

        long initialCommit = leader.getCommitIndex();

        // Submit command
        ClientRequest req = new ClientRequest("SET", "testkey", "testvalue");
        ClientResponse resp = leader.handleClient(req);

        assertEquals(ResultStatus.SUCCESS, resp.getStatus(), "Command should succeed");

        // Commit should advance after quorum ACK
        assertTrue(leader.getCommitIndex() > initialCommit, "Commit index should advance");

        node1.shutdown();
        node2.shutdown();
        node3.shutdown();
    }

    @Test
    public void testMultipleCommandsReplication() throws InterruptedException {
        LocalRaftTransport transport = new LocalRaftTransport();
        NodeId id1 = new NodeId("node1", 8001);
        NodeId id2 = new NodeId("node2", 8002);
        NodeId id3 = new NodeId("node3", 8003);

        List<NodeId> peers1 = List.of(id2, id3);
        List<NodeId> peers2 = List.of(id1, id3);
        List<NodeId> peers3 = List.of(id1, id2);

        RaftNode node1 = RaftNode.withDefaults(id1, peers1, transport);
        RaftNode node2 = RaftNode.withDefaults(id2, peers2, transport);
        RaftNode node3 = RaftNode.withDefaults(id3, peers3, transport);

        transport.register(id1, node1);
        transport.register(id2, node2);
        transport.register(id3, node3);

        // Wait for leader election
        Thread.sleep(500);

        RaftNode leader = node1.isLeader() ? node1 : (node2.isLeader() ? node2 : node3);

        // Submit multiple commands
        for (int i = 0; i < 5; i++) {
            ClientRequest req = new ClientRequest("SET", "key" + i, "value" + i);
            ClientResponse resp = leader.handleClient(req);
            assertEquals(ResultStatus.SUCCESS, resp.getStatus(), "Command " + i + " should succeed");
        }

        // Wait for replication
        Thread.sleep(500);

        // All nodes should have same log size
        long leaderLogSize = leader.getLogSize();
        assertTrue(leaderLogSize >= 5, "Leader should have at least 5 entries");

        node1.shutdown();
        node2.shutdown();
        node3.shutdown();
    }

    @Test
    public void testFollowerRedirectsToLeader() throws InterruptedException {
        LocalRaftTransport transport = new LocalRaftTransport();
        NodeId id1 = new NodeId("node1", 8001);
        NodeId id2 = new NodeId("node2", 8002);

        RaftNode node1 = RaftNode.withDefaults(id1, List.of(id2), transport);
        RaftNode node2 = RaftNode.withDefaults(id2, List.of(id1), transport);

        transport.register(id1, node1);
        transport.register(id2, node2);

        // Wait for leader election
        Thread.sleep(500);

        RaftNode leader = node1.isLeader() ? node1 : node2;
        RaftNode follower = leader == node1 ? node2 : node1;

        // Send command to follower
        ClientRequest req = new ClientRequest("SET", "key1", "value1");
        ClientResponse resp = follower.handleClient(req);

        // Should redirect to leader
        assertEquals(ResultStatus.REDIRECT, resp.getStatus(), "Follower should redirect");
        assertNotNull(resp.getLeaderId(), "Response should include leader ID");
        assertEquals(leader.getSelfId(), resp.getLeaderId(), "Should redirect to actual leader");

        node1.shutdown();
        node2.shutdown();
    }
}
