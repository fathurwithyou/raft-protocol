package allyouneed.kv.command;

import allyouneed.kv.KeyValueStore;

public class PingCommand implements Command {
    @Override
    public Object apply(KeyValueStore store) {
        return store.ping();
    }
}
