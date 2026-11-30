package ru.nsu.raft.rpc;

public record AppendEntriesResponse(
    long term,
    boolean success,
    long lastLogIndex,
    long commitIndex,
    boolean entriesCommitted
) {}
