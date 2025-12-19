package allyouneed.kv.command;

import allyouneed.kv.KeyValueStore;

public class StrlenCommand implements Command {
    private final String key;

    public StrlenCommand(String key) {
        this.key = key;
    }

    @Override
    public Object apply(KeyValueStore store) {
        return store.strlen(key);
    }
}
