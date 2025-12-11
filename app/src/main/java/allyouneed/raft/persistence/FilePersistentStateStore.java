package allyouneed.raft.persistence;

import allyouneed.common.NodeId;
import allyouneed.util.JsonUtils;
import allyouneed.util.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;

public class FilePersistentStateStore implements PersistentStateStore {
    private final Path file;
    private final LoggerFactory.Logger logger = LoggerFactory.getLogger(FilePersistentStateStore.class);

    public FilePersistentStateStore(Path file) {
        this.file = file;
    }

    @Override
    public Optional<PersistentState> load() {
        if (!Files.exists(file)) {
            return Optional.empty();
        }
        try {
            String json = Files.readString(file, StandardCharsets.UTF_8);
            Persisted dto = JsonUtils.fromJson(json, Persisted.class);
            return Optional.of(new PersistentState(dto.currentTerm, dto.votedFor));
        } catch (Exception e) {
            logger.warn("Failed to load persistent state from %s: %s", file, e.getMessage());
            return Optional.empty();
        }
    }

    @Override
    public void save(PersistentState state) {
        try {
            Files.createDirectories(file.getParent());
            Persisted dto = new Persisted();
            dto.currentTerm = state.currentTerm();
            dto.votedFor = state.votedFor();
            String json = JsonUtils.toJson(dto);
            Files.writeString(file, json, StandardCharsets.UTF_8);
        } catch (IOException ignored) {
            logger.error("Failed to persist state to %s", file);
        }
    }

    private static class Persisted {
        public long currentTerm;
        public NodeId votedFor;
    }
}
