package ru.nsu.raft.api;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import ru.nsu.raft.node.event.ClientEntryReceived;
import ru.nsu.raft.runtime.EventQueue;
import ru.nsu.raft.support.NodeFixture;

import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class ClientRoutingTest {
    @ParameterizedTest
    @ValueSource(strings = {"/query", "/cas", "/lock", "/release"})
    void redirectsBeforeAppendAndReturnsConflictAfterAppend(String path) throws Exception {
        var f = new NodeFixture("b","c");
        var queue = mock(EventQueue.class);
        var mvc = MockMvcBuilders.standaloneSetup(
            new ClientController(queue, f.node.properties(), new MockEnvironment())).build();
        var body = """
            {"key":"k","expected":null,"new":1,"value":null,"owner_id":"A","ttl":1}
            """;
        var request = post(path).contentType("application/json").content(body);
        doAnswer(call -> {
            f.node.handle(call.getArgument(0, ClientEntryReceived.class));
            return null;
        }).when(queue).post(any());
        mvc.perform(post(path).contentType("application/json").content("{}"))
            .andExpect(status().is(422)).andExpect(jsonPath("$.detail[0].type").exists());
        mvc.perform(request).andExpect(status().is(503)).andExpect(jsonPath("$.error").value("leader_unknown"));
        f.node.setLeader("b");
        mvc.perform(request).andExpect(status().is(307)).andExpect(redirectedUrl("http://localhost:9999"+path));
        f.timeout();
        f.vote("b",1,true);
        if (path.equals("/lock") || path.equals("/release")) {
            mvc.perform(request).andExpect(status().is(503)).andExpect(jsonPath("$.error").value("leader_not_ready"));
        }
        f.acknowledge(f.lastAppend("b"),1,true);
        doAnswer(call -> {
            f.node.handle(call.getArgument(0, ClientEntryReceived.class));
            f.vote("b",2,false);
            return null;
        }).when(queue).post(any());
        mvc.perform(request).andExpect(status().is(409)).andExpect(jsonPath("$.error").value("entry_lost"));
    }
}
