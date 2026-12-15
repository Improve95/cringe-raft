package ru.nsu.raft.node.event;

import ru.nsu.raft.node.Command;

public record LeaseDeadline(long term, Command.Expire expire) implements RaftEvent {}
