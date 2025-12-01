package allyouneed.raft;

import allyouneed.kv.InMemoryKeyValueStore;
import allyouneed.kv.KeyValueStore;
import allyouneed.kv.command.AppendCommand;
import allyouneed.kv.command.Command;
import allyouneed.kv.command.DelCommand;
import allyouneed.kv.command.GetCommand;
import allyouneed.kv.command.PingCommand;
import allyouneed.kv.command.SetCommand;
import allyouneed.kv.command.StrlenCommand;
import allyouneed.raft.log.LogEntry;

import java.nio.charset.StandardCharsets;

/**
 * Default state machine placeholder. Will be wired to KeyValueStore.
 */
public class RaftStateMachine implements StateMachine {
    private final KeyValueStore store;

    public RaftStateMachine() {
        this(new InMemoryKeyValueStore());
    }

    public RaftStateMachine(KeyValueStore store) {
        this.store = store;
    }

    @Override
    public Object apply(LogEntry entry) {
        if (entry.getType() == LogEntry.Type.MEMBERSHIP) {
            // Membership changes are handled by RaftContext, not by KV store
            return null;
        }
        String payload = new String(entry.getData(), StandardCharsets.UTF_8);
        Command cmd = parseCommand(payload);
        return cmd.apply(store);
    }

    public KeyValueStore getStore() {
        return store;
    }

    /**
     * Encode a command into a byte[] suitable for LogEntry data.
     */
    public static byte[] encode(String verb, String key, String value) {
        String safeKey = key == null ? "" : key;
        String safeValue = value == null ? "" : value;
        String payload = String.join("|", verb.toUpperCase(), safeKey, safeValue);
        return payload.getBytes(StandardCharsets.UTF_8);
    }

    private Command parseCommand(String payload) {
        String[] parts = payload.split("\\|", -1);
        String op = parts[0].toUpperCase();
        String key = parts.length > 1 ? parts[1] : "";
        String value = parts.length > 2 ? parts[2] : "";
        return switch (op) {
            case "PING" -> new PingCommand();
            case "SET" -> new SetCommand(key, value);
            case "APPEND" -> new AppendCommand(key, value);
            case "DEL" -> new DelCommand(key);
            case "GET" -> new GetCommand(key);
            case "STRLEN" -> new StrlenCommand(key);
            default -> throw new IllegalArgumentException("Unknown command: " + op);
        };
    }
}
