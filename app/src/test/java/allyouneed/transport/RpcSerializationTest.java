package allyouneed.transport;

import allyouneed.common.NodeId;
import allyouneed.raft.log.LogEntry;
import allyouneed.raft.rpc.AppendEntriesRequest;
import allyouneed.raft.rpc.RequestVoteRequest;
import allyouneed.util.JsonUtils;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class RpcSerializationTest {

    @Test
    void testAppendEntriesRequestSerialization() {
        NodeId leader = new NodeId("127.0.0.1", 8000);
        LogEntry entry = new LogEntry(10, 2, LogEntry.Type.NORMAL, "data".getBytes());
        AppendEntriesRequest original = new AppendEntriesRequest(
                5, leader, 9, 2, List.of(entry), 8
        );

        String json = JsonUtils.toJson(original);
        AppendEntriesRequest decoded = JsonUtils.fromJson(json, AppendEntriesRequest.class);

        assertEquals(original.getTerm(), decoded.getTerm());
        assertEquals(original.getLeaderId().getPort(), decoded.getLeaderId().getPort());
        assertEquals(1, decoded.getEntries().size());
        assertEquals(10, decoded.getEntries().get(0).getIndex());
    }

    @Test
    void testRequestVoteRequestSerialization() {
        NodeId candidate = new NodeId("127.0.0.1", 9000);
        RequestVoteRequest original = new RequestVoteRequest(10, candidate, 50, 9);

        String json = JsonUtils.toJson(original);
        RequestVoteRequest decoded = JsonUtils.fromJson(json, RequestVoteRequest.class);

        assertEquals(original.getTerm(), decoded.getTerm());
        assertEquals(original.getCandidateId().getHost(), decoded.getCandidateId().getHost());
        assertEquals(original.getLastLogIndex(), decoded.getLastLogIndex());
    }
}