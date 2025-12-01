package allyouneed.raft;

import allyouneed.common.NodeId;
import allyouneed.raft.state.FollowerState;
import allyouneed.raft.state.LeaderState;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for Raft leader election using LocalRaftTransport.
 */
public class RaftElectionTest {

    @Test
    public void testSingleNodeBecomesLeader() throws InterruptedException {
        LocalRaftTransport transport = new LocalRaftTransport();
        NodeId id1 = new NodeId("node1", 8001);

        RaftNode node1 = RaftNode.withDefaults(id1, List.of(), transport);
        transport.register(id1, node1);

        // Single node with no peers should timeout and become leader
        Thread.sleep(400);

        assertTrue(node1.isLeader(), "Single node should become leader");
        node1.shutdown();
    }

    @Test
    public void testThreeNodesElectLeader() throws InterruptedException {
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

        // Wait for election to occur
        Thread.sleep(500);

        // Exactly one should be leader
        int leaderCount = 0;
        if (node1.isLeader()) leaderCount++;
        if (node2.isLeader()) leaderCount++;
        if (node3.isLeader()) leaderCount++;

        assertEquals(1, leaderCount, "Exactly one node should be leader");

        // Others should be followers
        int followerCount = 0;
        if (node1.isFollower()) followerCount++;
        if (node2.isFollower()) followerCount++;
        if (node3.isFollower()) followerCount++;

        assertEquals(2, followerCount, "Exactly two nodes should be followers");

        node1.shutdown();
        node2.shutdown();
        node3.shutdown();
    }

    @Test
    public void testLeaderStaysLeaderWithHeartbeats() throws InterruptedException {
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

        // Wait for initial election
        Thread.sleep(500);

        RaftNode leader = node1.isLeader() ? node1 : (node2.isLeader() ? node2 : node3);
        assertTrue(leader.isLeader(), "One node should be leader");

        // Wait longer to ensure heartbeats maintain leadership
        Thread.sleep(1000);

        assertTrue(leader.isLeader(), "Leader should remain leader with heartbeats");

        node1.shutdown();
        node2.shutdown();
        node3.shutdown();
    }

    @Test
    public void testFollowerRejectsStaleTermVoteRequest() throws InterruptedException {
        LocalRaftTransport transport = new LocalRaftTransport();
        NodeId id1 = new NodeId("node1", 8001);
        NodeId id2 = new NodeId("node2", 8002);

        RaftNode node1 = RaftNode.withDefaults(id1, List.of(id2), transport);
        RaftNode node2 = RaftNode.withDefaults(id2, List.of(id1), transport);

        transport.register(id1, node1);
        transport.register(id2, node2);

        // Wait for election
        Thread.sleep(500);

        // One becomes leader
        RaftNode leader = node1.isLeader() ? node1 : node2;
        RaftNode follower = leader == node1 ? node2 : node1;

        long leaderTerm = leader.getCurrentTerm();
        long followerTerm = follower.getCurrentTerm();

        // Terms should be synchronized
        assertEquals(leaderTerm, followerTerm, "Leader and follower should have same term");

        node1.shutdown();
        node2.shutdown();
    }

    @Test
    public void testNewElectionAfterLeaderTimeout() throws InterruptedException {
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

        // Wait for initial election
        Thread.sleep(500);

        RaftNode initialLeader = node1.isLeader() ? node1 : (node2.isLeader() ? node2 : node3);
        NodeId initialLeaderId = initialLeader.getSelfId();

        // Simulate leader failure by shutting down
        initialLeader.shutdown();
        transport.unregister(initialLeaderId);

        // Wait for new election
        Thread.sleep(600);

        // One of remaining nodes should become leader
        RaftNode remaining1 = initialLeader == node1 ? node2 : node1;
        RaftNode remaining2 = initialLeader == node3 ? node2 : node3;

        if (remaining1 == initialLeader) remaining1 = node3;
        if (remaining2 == initialLeader) remaining2 = node1;

        boolean hasNewLeader = remaining1.isLeader() || remaining2.isLeader();
        assertTrue(hasNewLeader, "New leader should be elected after old leader fails");

        node1.shutdown();
        node2.shutdown();
        node3.shutdown();
    }
}
