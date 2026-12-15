package ru.nsu.raft.node.event;

import java.util.concurrent.CompletableFuture;

public record ReadKey(String key, CompletableFuture<String> reply) implements RaftEvent {
    public void fail(Throwable error) { reply.completeExceptionally(error); }
}
