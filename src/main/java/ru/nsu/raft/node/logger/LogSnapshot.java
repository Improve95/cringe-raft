package ru.nsu.raft.node.logger;

import java.util.List;

public record LogSnapshot(List<LogEntry> entries, long commitIndex, State state) {
    public LogSnapshot(List<LogEntry> entries, long commitIndex) {
        this(entries, commitIndex, new State(
            commitIndex == 0 ? null : entries.get(Math.toIntExact(commitIndex - 1)),
            commitIndex,
            entries.isEmpty() ? null : entries.getLast(),
            entries.size()));
    }

    public LogSnapshot {
        entries = List.copyOf(entries);
    }

    public record State(
        LogEntry lastCommittedEntry,
        long lastCommittedIndex,
        LogEntry lastEntry,
        long lastIndex
    ) {
    }
}
