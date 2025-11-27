package allyouneed.kv.command;

import allyouneed.kv.KeyValueStore;

public interface Command {
    Object apply(KeyValueStore store);
}
