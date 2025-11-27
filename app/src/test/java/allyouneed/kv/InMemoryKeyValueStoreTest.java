package allyouneed.kv;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class InMemoryKeyValueStoreTest {

    @Test
    void basicCrudAndAppend() {
        KeyValueStore store = new InMemoryKeyValueStore();

        assertEquals("PONG", store.ping());

        assertEquals("", store.get("missing"));
        assertEquals(0, store.strlen("missing"));

        assertEquals("OK", store.set("k", "v"));
        assertEquals("v", store.get("k"));
        assertEquals(1, store.strlen("k"));

        assertEquals("OK", store.append("k", "123"));
        assertEquals("v123", store.get("k"));
        assertEquals(4, store.strlen("k"));

        assertEquals("v123", store.del("k"));
        assertEquals("", store.get("k"));
        assertEquals("", store.del("k")); // deleting missing returns empty
    }
}
