package allyouneed.kv;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class InMemoryKeyValueStore implements KeyValueStore {
    private final ConcurrentMap<String, String> store = new ConcurrentHashMap<>();

    @Override
    public String get(String key) {
        return store.getOrDefault(key, "");
    }

    @Override
    public String set(String key, String value) {
        store.put(key, value);
        return "OK";
    }

    @Override
    public String del(String key) {
        String removed = store.remove(key);
        return removed == null ? "" : removed;
    }

    @Override
    public String append(String key, String value) {
        store.merge(key, value, String::concat);
        return "OK";
    }

    @Override
    public int strlen(String key) {
        return store.getOrDefault(key, "").length();
    }

    @Override
    public String ping() {
        return "PONG";
    }
}
