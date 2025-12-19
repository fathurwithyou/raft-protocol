package allyouneed.kv.command;

import allyouneed.kv.KeyValueStore;

public class DelCommand implements Command {
    private final String key;

    public DelCommand(String key) {
        this.key = key;
    }

    @Override
    public Object apply(KeyValueStore store) {
        return store.del(key);
    }
}
