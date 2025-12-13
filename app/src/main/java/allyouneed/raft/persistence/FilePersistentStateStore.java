package allyouneed.raft.persistence;

import allyouneed.common.NodeId;
import allyouneed.util.JsonUtils;
import allyouneed.util.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

public class FilePersistentStateStore implements PersistentStateStore {
    private final Path filePath;
    private final LoggerFactory.Logger logger = LoggerFactory.getLogger(FilePersistentStateStore.class);

    public FilePersistentStateStore(Path filePath) {
        this.filePath = filePath;
    }

    @Override
    public synchronized Optional<PersistentState> load() {
        if (!Files.exists(filePath)) {
            return Optional.empty();
        }
        try {
            String json = Files.readString(filePath);
            StateDto dto = JsonUtils.fromJson(json, StateDto.class);
            if (dto == null) {
                return Optional.empty();
            }
            List<NodeId> peers = dto.peers != null ? dto.peers : new ArrayList<>();
            return Optional.of(new PersistentState(dto.currentTerm, dto.votedFor, peers));
        } catch (IOException e) {
            logger.error("Failed to load persistent state", e);
            return Optional.empty();
        }
    }

    @Override
    public synchronized void save(PersistentState state) {
        try {
            if (filePath.getParent() != null) {
                Files.createDirectories(filePath.getParent());
            }
            StateDto dto = new StateDto();
            dto.currentTerm = state.currentTerm();
            dto.votedFor = state.votedFor();
            dto.peers = state.peers();
            
            String json = JsonUtils.toJson(dto);
            Files.writeString(filePath, json, 
                StandardOpenOption.CREATE, 
                StandardOpenOption.WRITE, 
                StandardOpenOption.TRUNCATE_EXISTING, 
                StandardOpenOption.SYNC);
        } catch (IOException e) {
            logger.error("Failed to save persistent state", e);
        }
    }

    // Internal DTO for JSON serialization
    private static class StateDto {
        long currentTerm;
        NodeId votedFor;
        List<NodeId> peers;
    }
}