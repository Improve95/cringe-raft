package ru.nsu.raft.api;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ru.nsu.raft.config.ClusterProperties;
import ru.nsu.raft.node.RaftNode;
import ru.nsu.raft.node.event.ClientEntryReceived;
import ru.nsu.raft.node.logger.LogSnapshot;
import ru.nsu.raft.runtime.EventQueue;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

@RestController
@Tag(name = "Лог", description = "Чтение лога и отправка команд лидеру")
public class LogController {
    private final RaftNode node;
    private final EventQueue queue;
    private final long timeoutMillis;

    public LogController(RaftNode node, EventQueue queue, ClusterProperties properties) {
        this.node = node;
        this.queue = queue;
        timeoutMillis = properties.rpcTimeout().toMillis();
    }

    @GetMapping("/log")
    @Operation(summary = "Получить локальный снимок лога и индекс фиксации")
    public LogSnapshot log() {
        var snapshot = node.snapshot().log();
        var entries = snapshot.entries().stream().map(entry ->
            entry.operation() instanceof ru.nsu.raft.node.Command.LeaseCommand
                ? new ru.nsu.raft.node.logger.LogEntry(entry.index(), entry.term(), null) : entry).toList();
        return new LogSnapshot(entries, snapshot.commitIndex());
    }

    @PostMapping("/entries")
    @Operation(
        summary = "Добавить команду в лог",
        description = "Запрос отправляется лидеру. Успешный ответ возвращается после фиксации записи большинством узлов."
    )
    public EntryResponse addEntry(@RequestBody EntryRequest request)
        throws ExecutionException, InterruptedException {
        var reply = new CompletableFuture<ru.nsu.raft.node.ApplyResult>().orTimeout(timeoutMillis, TimeUnit.MILLISECONDS);
        queue.post(new ClientEntryReceived(new ru.nsu.raft.node.Command.Legacy(request.command()), reply));
        var result = reply.get();
        return new EntryResponse(result.index(), result.term());
    }
}
