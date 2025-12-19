package allyouneed.raft.persistence;

import java.util.Optional;

public interface PersistentStateStore {
    Optional<PersistentState> load();

    void save(PersistentState state);
}
