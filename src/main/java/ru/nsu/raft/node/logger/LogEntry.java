package ru.nsu.raft.node.logger;

public record LogEntry(long index, long term, String command,
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    ru.nsu.raft.node.Command operation) {
    public LogEntry(long index, long term, String command) {
        this(index, term, command, null);
    }

    public LogEntry {
        if (index < 1 || term < 0) {
            throw new IllegalArgumentException("Log entry index must be positive and term nonnegative");
        }
    }
}
