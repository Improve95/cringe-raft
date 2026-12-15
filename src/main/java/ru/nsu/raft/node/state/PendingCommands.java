package ru.nsu.raft.node.state;

import ru.nsu.raft.api.NotLeaderException;
import ru.nsu.raft.node.ApplyResult;
import ru.nsu.raft.node.logger.LogEntry;
import java.util.HashMap;
import java.util.concurrent.CompletableFuture;

final class PendingCommands {
    private record Pending(long term, boolean legacy, CompletableFuture<ApplyResult> reply) {
        void lost() {
            if (legacy) reply.completeExceptionally(new NotLeaderException(null));
            else reply.complete(new ApplyResult(0, term, "entry_lost"));
        }
    }

    private final HashMap<Long, Pending> replies = new HashMap<>();

    void add(LogEntry entry, CompletableFuture<ApplyResult> reply) {
        replies.put(entry.index(), new Pending(entry.term(), entry.operation() == null, reply));
    }

    void complete(ApplyResult result) {
        var pending = replies.remove(result.index());
        if (pending == null) return;
        if (pending.term == result.term()) pending.reply.complete(result);
        else pending.lost();
    }

    void removeExpired() {
        replies.values().removeIf(p -> p.reply.isDone());
    }

    void failAll() {
        replies.values().forEach(Pending::lost);
        replies.clear();
    }
}
