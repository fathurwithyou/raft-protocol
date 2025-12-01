package allyouneed.raft.state;

import allyouneed.common.NodeId;
import allyouneed.util.JsonUtils;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;

/**
 * File-based implementation of PersistentState.
 * Stores currentTerm and votedFor in a JSON file.
 */
public class FilePersistentState implements PersistentState {
    private final Path stateFile;
    private StateData cache;

    public FilePersistentState(Path stateFile) {
        this.stateFile = stateFile;
        this.cache = loadFromDisk();
    }

    @Override
    public long loadCurrentTerm() {
        return cache.currentTerm;
    }

    @Override
    public void saveCurrentTerm(long term) {
        cache.currentTerm = term;
        saveToDisk();
    }

    @Override
    public NodeId loadVotedFor() {
        return cache.votedFor;
    }

    @Override
    public void saveVotedFor(NodeId votedFor) {
        cache.votedFor = votedFor;
        saveToDisk();
    }

    @Override
    public void clearVotedFor() {
        cache.votedFor = null;
        saveToDisk();
    }

    private StateData loadFromDisk() {
        if (!Files.exists(stateFile)) {
            return new StateData();
        }
        try {
            String json = Files.readString(stateFile);
            return JsonUtils.fromJson(json, StateData.class);
        } catch (IOException e) {
            System.err.println("Failed to load persistent state: " + e.getMessage());
            return new StateData();
        }
    }

    private void saveToDisk() {
        try {
            // Ensure parent directory exists
            if (stateFile.getParent() != null) {
                Files.createDirectories(stateFile.getParent());
            }
            String json = JsonUtils.toJson(cache);
            Files.writeString(stateFile, json, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        } catch (IOException e) {
            System.err.println("Failed to save persistent state: " + e.getMessage());
        }
    }

    public static class StateData {
        private long currentTerm = 0;
        private NodeId votedFor = null;

        public long getCurrentTerm() {
            return currentTerm;
        }

        public void setCurrentTerm(long currentTerm) {
            this.currentTerm = currentTerm;
        }

        public NodeId getVotedFor() {
            return votedFor;
        }

        public void setVotedFor(NodeId votedFor) {
            this.votedFor = votedFor;
        }
    }
}
