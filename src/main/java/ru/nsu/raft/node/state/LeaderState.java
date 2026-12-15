package ru.nsu.raft.node.state;

import lombok.extern.slf4j.Slf4j;
import ru.nsu.raft.config.ClusterProperties.Peer;
import ru.nsu.raft.node.NodeRole;
import ru.nsu.raft.node.RaftNode;
import ru.nsu.raft.node.event.AppendEntriesResponseReceived;
import ru.nsu.raft.node.event.ClientEntryReceived;
import ru.nsu.raft.rpc.AppendEntriesRequest;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;
import ru.nsu.raft.node.Command;
import ru.nsu.raft.node.ApplyResult;
import ru.nsu.raft.node.StateMachine.Lease;
import ru.nsu.raft.node.event.LeaseDeadline;

@Slf4j
public final class LeaderState extends AbstractRaftState {
    private final Map<String, PeerReplication> replication = new HashMap<>();
    private final PendingCommands pending = new PendingCommands();

    private record Timer(long deadline, long version, ScheduledFuture<?> task) {
        void cancel() {
            if (task != null) task.cancel(false);
        }
    }

    private final Map<String, Timer> timers = new HashMap<>();
    private long barrier;

    public LeaderState(RaftNode node) {
        super(node);
    }

    @Override
    public NodeRole role() {
        return NodeRole.LEADER;
    }

    @Override
    public void onEnter() {
        node.setLeader(node.properties().nodeId());
        node.electionTimer().cancel();
        node.properties().peers().forEach(peer ->
            replication.put(peer.id(), new PeerReplication(node.log().lastIndex() + 1)));
        // Raft §5.4.2: запись текущего терма позволяет зафиксировать унаследованный префикс.
        barrier = node.log().append(node.term(), null).index();
        advanceCommitIndex();
        node.heartbeatScheduler().start();
        broadcast();
    }

    @Override
    public void onExit() {
        node.heartbeatScheduler().stop();
        timers.values().forEach(Timer::cancel);
        pending.failAll();
    }

    @Override
    public void onHeartbeatTick() {
        pending.removeExpired();
        broadcast();
    }

    @Override
    public void onClientEntry(ClientEntryReceived event) {
        if (event.reply().isDone()) {
            return;
        }
        Command command = event.request();
        if (command instanceof Command.LeaseCommand lease) {
            if (node.machine().lastApplied() < barrier) {
                event.reply().complete(new ApplyResult(0, node.term(), "leader_not_ready"));
                return;
            }
            String key = lease.key();
            var active = node.machine().leases().get(key);
            if (active != null) expireIfDue(new Command.Expire(key, active.owner(), active.version()));
            if (command instanceof Command.Release release) {
                long version = active != null && active.owner().equals(release.owner()) ? active.version() : 0;
                command = new Command.Release(key, release.owner(), version);
            }
        }
        var entry = node.log().appendOperation(node.term(), command);
        pending.add(entry, event.reply());
        advanceCommitIndex();
        broadcast();
    }

    @Override
    protected void handleAppendEntriesResponse(AppendEntriesResponseReceived event) {
        var progress = replication.get(event.from());
        if (progress == null || event.request().term() != node.term() || !progress.acknowledge(event)) {
            return;
        }
        boolean committed = advanceCommitIndex();
        if (committed) {
            broadcast();
        } else if (!event.response().success() || progress.nextIndex() <= node.log().lastIndex()) {
            node.properties().peers().stream()
                .filter(peer -> peer.id().equals(event.from()))
                .findFirst()
                .ifPresent(this::sendAppendEntries);
        }
    }

    private void applied(ApplyResult result) {
        if (result.index() == barrier) {
            node.machine().leases().forEach(this::arm);
        } else if (result.index() > barrier && result.error() == null &&
            node.log().entryAt(result.index()).operation() instanceof Command.LeaseCommand command) {
            String key = command.key();
            var active = node.machine().leases().get(key);
            if (active == null || active.version() == result.index()) arm(key, active);
        }
        pending.complete(result);
    }

    private void arm(String key, Lease lease) {
        Timer old = timers.remove(key);
        if (old != null) old.cancel();
        if (lease == null) return;
        long deadline = node.heartbeatScheduler().now() + lease.nanos();
        var event = new LeaseDeadline(node.term(), new Command.Expire(key, lease.owner(), lease.version()));
        timers.put(key, new Timer(deadline, lease.version(), node.heartbeatScheduler().schedule(event, lease.nanos())));
    }

    public void deadline(LeaseDeadline event) {
        if (event.term() == node.term() && expireIfDue(event.expire())) {
            advanceCommitIndex();
            broadcast();
        }
    }

    private boolean expireIfDue(Command.Expire expire) {
        Timer timer = timers.get(expire.key());
        if (timer == null || timer.version() != expire.version()
            || node.heartbeatScheduler().now() - timer.deadline() < 0) return false;
        timers.remove(expire.key()).cancel();
        node.log().appendOperation(node.term(), expire);
        return true;
    }

    private void broadcast() {
        node.properties().peers().forEach(this::sendAppendEntries);
    }

    private void sendAppendEntries(Peer peer) {
        var progress = replication.get(peer.id());
        long previousIndex = progress.nextIndex() - 1;
        var request = new AppendEntriesRequest(
            node.term(),
            node.properties().nodeId(),
            previousIndex,
            node.log().termAt(previousIndex),
            node.log().entriesFrom(progress.nextIndex()),
            node.log().commitIndex());

        node.peerClient().appendEntries(peer, progress.nextRequestId(), request);
    }

    private boolean advanceCommitIndex() {
        for (long index = node.log().lastIndex(); index > node.log().commitIndex(); index--) {
            if (node.log().termAt(index) == node.term() && replicatedOnMajority(index)) {
                node.commitThrough(index, this::applied);
                return true;
            }
        }
        return false;
    }

    private boolean replicatedOnMajority(long index) {
        long replicas = 1 + replication.values().stream().filter(peer -> peer.matchIndex() >= index).count();
        return replicas >= node.properties().quorum();
    }
}
