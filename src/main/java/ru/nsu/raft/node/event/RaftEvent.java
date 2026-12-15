package ru.nsu.raft.node.event;

public sealed interface RaftEvent permits
    ReadKey,
    LeaseDeadline,
    NodeStarted,
    ElectionTimeout,
    HeartbeatTick,
    RequestVoteReceived,
    AppendEntriesReceived,
    VoteResponseReceived,
    AppendEntriesResponseReceived,
    ClientEntryReceived {
    default void fail(Throwable error) {}
}
