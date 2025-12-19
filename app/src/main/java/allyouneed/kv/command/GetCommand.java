package allyouneed.kv.command;

import allyouneed.kv.KeyValueStore;

public class GetCommand implements Command {
    private final String key;

    public GetCommand(String key) {
        this.key = key;
    }

    @Override
    public Object apply(KeyValueStore store) {
        return store.get(key);
    }
}
