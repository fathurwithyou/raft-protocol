package allyouneed.raft.persistence;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

public class InMemoryPersistentStateStore implements PersistentStateStore {
    private final AtomicReference<PersistentState> state = new AtomicReference<>();

    @Override
    public Optional<PersistentState> load() {
        return Optional.ofNullable(state.get());
    }

    @Override
    public void save(PersistentState state) {
        this.state.set(state);
    }
}
