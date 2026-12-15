package ru.nsu.raft.node;

public record ApplyResult(long index, long term, String error) {}
