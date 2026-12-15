package ru.nsu.raft.node;

import com.fasterxml.jackson.annotation.JsonTypeInfo;

@com.fasterxml.jackson.annotation.JsonSubTypes({
    @com.fasterxml.jackson.annotation.JsonSubTypes.Type(Command.Put.class),
    @com.fasterxml.jackson.annotation.JsonSubTypes.Type(Command.Cas.class),
    @com.fasterxml.jackson.annotation.JsonSubTypes.Type(Command.Lock.class),
    @com.fasterxml.jackson.annotation.JsonSubTypes.Type(Command.Release.class),
    @com.fasterxml.jackson.annotation.JsonSubTypes.Type(Command.Expire.class)
})
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "op")
public sealed interface Command {
    record Legacy(String text) implements Command {}
    record Put(String key, String json) implements Command {}
    record Cas(String key, String expected, String replacement) implements Command {}
    sealed interface LeaseCommand extends Command {
        String key();
        String owner();
    }
    record Lock(String key, String owner, long nanos) implements LeaseCommand {}
    record Release(String key, String owner, long version) implements LeaseCommand {}
    record Expire(String key, String owner, long version) implements LeaseCommand {}
}
