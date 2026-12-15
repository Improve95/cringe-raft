package ru.nsu.raft.node;

import org.junit.jupiter.api.Test;
import ru.nsu.raft.node.event.*;
import ru.nsu.raft.node.logger.LogEntry;
import ru.nsu.raft.support.NodeFixture;

import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

class MachineTest {
    private CompletableFuture<ApplyResult> submit(NodeFixture f, Command command) {
        var reply = new CompletableFuture<ApplyResult>();
        f.node.handle(new ClientEntryReceived(command, reply));
        return reply;
    }

    @Test
    void quorumAppliesBatchEvenAfterTimeoutAndDistinguishesLostEntries() {
        var f = new NodeFixture("b","c");
        f.timeout();
        f.vote("b", 1, true);
        var lock = new Command.Lock("k","A",10);
        assertThat(submit(f, lock).resultNow().error()).isEqualTo("leader_not_ready");
        var timeout = submit(f, new Command.Put("k","null"));
        timeout.cancel(false);
        var cas = submit(f, new Command.Cas("k","null","1"));
        assertThat(f.node.machine().lastApplied()).isZero();
        f.acknowledge(f.lastAppend("b"),1,true);
        assertThat(cas.resultNow()).isEqualTo(new ApplyResult(3,1,null));
        assertThat(f.node.machine().get("k")).isEqualTo("1");
        submit(f, lock);
        f.acknowledge(f.lastAppend("b"),1,true);
        submit(f, lock);
        var release = submit(f, new Command.Release("k","A",0));
        f.acknowledge(f.lastAppend("b"),1,true);
        assertThat(release.resultNow().error()).isEqualTo("lease_changed");
        var lost = submit(f, new Command.Put("k","2"));
        f.vote("b",2,false);
        assertThat(lost.resultNow().error()).isEqualTo("entry_lost");
        assertThat(f.node.machine().get("k")).isEqualTo("1");
    }

    @Test
    void renewalFencesOldTimerAndLateRequestOrdersExpiryFirst() {
        var f = new NodeFixture();
        f.timeout();
        submit(f, new Command.Lock("k","A",10));
        when(f.heartbeat.now()).thenReturn(5L);
        submit(f, new Command.Lock("k","A",20));
        when(f.heartbeat.now()).thenReturn(10L);
        f.node.handle(new LeaseDeadline(1,new Command.Expire("k","A",2)));
        var b = new Command.Lock("k","B",20);
        assertThat(submit(f,b).resultNow().error()).isEqualTo("lease_held");
        when(f.heartbeat.now()).thenReturn(25L);
        assertThat(submit(f,b).resultNow()).isEqualTo(new ApplyResult(6,1,null));
        assertThat(submit(f,new Command.Lock("k","A",10)).resultNow().error()).isEqualTo("owner_retired");
    }

    @Test
    void replayIsDeterministic() {
        var a = new StateMachine();
        var b = new StateMachine();
        String value = "{\"a\":[1,true],\"b\":1.000000000000000001}";
        Command[] commands = {
            new Command.Put("k",value), new Command.Lock("k","A",10),
            new Command.Cas("k","{\"b\":1,\"a\":[1,true]}","false"),
            new Command.Cas("k","{\"b\":1.000000000000000001,\"a\":[1.0,true]}","null"),
            new Command.Expire("k","A",2), new Command.Lock("k","B",20),
            new Command.Lock("k","A",20)
        };
        for (Command command : commands) {
            var entry = new LogEntry(a.lastApplied()+1,1,null,command);
            var result = a.apply(entry);
            assertThat(b.apply(entry)).isEqualTo(result);
            if (entry.index()==3) assertThat(result.error()).isEqualTo("mismatch");
            if (entry.index()==7) assertThat(result.error()).isEqualTo("owner_retired");
            assertThat(b.leases()).isEqualTo(a.leases());
            assertThat(b.get("k")).isEqualTo(a.get("k"));
            assertThat(b.lastApplied()).isEqualTo(a.lastApplied());
        }
        assertThat(a.get("k")).isEqualTo("null");
    }
}
