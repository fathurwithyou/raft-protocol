package allyouneed.kv;

public interface KeyValueStore {
    String get(String key);

    String set(String key, String value);

    String del(String key);

    String append(String key, String value);

    int strlen(String key);

    String ping();
}
