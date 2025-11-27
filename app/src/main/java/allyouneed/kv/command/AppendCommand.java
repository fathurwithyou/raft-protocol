package allyouneed.kv.command;

import allyouneed.kv.KeyValueStore;

public class AppendCommand implements Command {
    private final String key;
    private final String value;

    public AppendCommand(String key, String value) {
        this.key = key;
        this.value = value;
    }

    @Override
    public Object apply(KeyValueStore store) {
        return store.append(key, value);
    }
}
