package allyouneed.raft;

import allyouneed.kv.KeyValueStore;
import allyouneed.raft.log.LogEntry;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RaftStateMachineTest {

    @Test
    void appliesEncodedCommandsToStore() {
        RaftStateMachine sm = new RaftStateMachine();
        KeyValueStore store = sm.getStore();

        sm.apply(new LogEntry(1, 1, LogEntry.Type.NORMAL, RaftStateMachine.encode("SET", "a", "x")));
        sm.apply(new LogEntry(2, 1, LogEntry.Type.NORMAL, RaftStateMachine.encode("APPEND", "a", "y")));
        sm.apply(new LogEntry(3, 1, LogEntry.Type.NORMAL, RaftStateMachine.encode("SET", "b", "z")));
        Object getA = sm.apply(new LogEntry(4, 1, LogEntry.Type.NORMAL, RaftStateMachine.encode("GET", "a", "")));
        Object strlenB = sm.apply(new LogEntry(5, 1, LogEntry.Type.NORMAL, RaftStateMachine.encode("STRLEN", "b", "")));
        Object delA = sm.apply(new LogEntry(6, 1, LogEntry.Type.NORMAL, RaftStateMachine.encode("DEL", "a", "")));

        assertEquals("xy", getA);
        assertEquals(1, strlenB);
        assertEquals("xy", delA);
        assertEquals("z", store.get("b"));
        assertEquals("", store.get("a"));
    }
}
