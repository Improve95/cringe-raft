package ru.nsu.raft.node.event;

import ru.nsu.raft.node.Command;
import ru.nsu.raft.node.ApplyResult;

import java.util.concurrent.CompletableFuture;

public record ClientEntryReceived(Command request, CompletableFuture<ApplyResult> reply) implements RaftEvent {

    @Override
    public void fail(Throwable error) {
        reply.completeExceptionally(error);
    }
}
