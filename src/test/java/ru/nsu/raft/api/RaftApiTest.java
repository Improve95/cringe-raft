package ru.nsu.raft.api;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import ru.nsu.raft.config.PeerClientProperties;
import ru.nsu.raft.node.NodeRole;
import ru.nsu.raft.node.RaftNode;
import ru.nsu.raft.node.event.ElectionTimeout;
import ru.nsu.raft.runtime.ElectionTimer;
import ru.nsu.raft.runtime.EventQueue;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.nullValue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {"raft.election-timeout-min=30s", "raft.election-timeout-max=30s",
    "RAFT_CONFIG=classpath:single-node.yaml", "spring.config.import=classpath:transport-test.yaml"})
@AutoConfigureMockMvc
@DirtiesContext
class RaftApiTest {
    @Autowired
    private MockMvc mvc;
    @Autowired
    private EventQueue queue;
    @Autowired
    private ElectionTimer timer;
    @Autowired
    private RaftNode node;
    @Autowired
    private PeerClientProperties transport;

    @Test
    void servesSnapshotsAndHandlesCommandsAndRpcs() throws Exception {
        await().atMost(Duration.ofSeconds(2)).until(() -> timer.epoch() > 0);
        mvc.perform(get("/status")).andExpect(status().isOk())
            .andExpect(jsonPath("$.nodeId").value("node-1"))
            .andExpect(jsonPath("$.role").value("FOLLOWER"))
            .andExpect(jsonPath("$.term").value(0))
            .andExpect(jsonPath("$.leaderId").value(nullValue()));
        assertThat(transport.connectTimeout()).isEqualTo(Duration.ofMillis(250));
        assertThat(transport.readTimeout()).isEqualTo(Duration.ofMillis(750));
        mvc.perform(post("/entries").contentType("application/json").content("{\"command\":\" \"}"))
            .andExpect(status().isBadRequest());
        postJson("/entries", "{\"command\":\"wrong-role\"}")
            .andExpect(status().isConflict());

        mvc.perform(get("/query").param("key","k")).andExpect(jsonPath("$.error").value("leader_unknown"));
        queue.post(new ElectionTimeout(timer.epoch()));
        await().atMost(Duration.ofSeconds(2)).until(() -> node.snapshot().status().role() == NodeRole.LEADER);
        postJson("/entries", "{\"command\":\"hello\"}")
            .andExpect(status().isOk()).andExpect(jsonPath("$.index").value(2))
            .andExpect(jsonPath("$.term").value(1));
        mvc.perform(get("/log")).andExpect(status().isOk()).andExpect(jsonPath("$.commitIndex").value(2))
            .andExpect(jsonPath("$.entries[1].command").value("hello"))
            .andExpect(jsonPath("$.state.lastCommittedEntry.command").value("hello"))
            .andExpect(jsonPath("$.state.lastCommittedIndex").value(2))
            .andExpect(jsonPath("$.state.lastEntry.command").value("hello"))
            .andExpect(jsonPath("$.state.lastIndex").value(2));

        for (String invalid : new String[]{"", "{", "{}", "{\"key\":1,\"value\":1}", "{\"key\":\"k\"}"}) {
            postJson("/query", invalid).andExpect(status().is(422)).andExpect(jsonPath("$.detail[0].loc[0]").value("body"));
        }
        mvc.perform(get("/query").param("key","")).andExpect(status().is(422));
        mvc.perform(get("/query").param("key","k")).andExpect(status().isNotFound());
        postJson("/query","{\"key\":\"k\",\"value\":null}").andExpect(jsonPath("$.leader_log_index").value(3));
        mvc.perform(get("/query").param("key","k")).andExpect(status().isOk()).andExpect(jsonPath("$.value").value(nullValue()));
        postJson("/query","{\"key\":\"k\",\"value\":42}").andExpect(jsonPath("$.leader_log_index").value(4));
        postJson("/query","{\"key\":\"\",\"value\":false}").andExpect(status().isOk());
        mvc.perform(get("/query").param("key","k")).andExpect(jsonPath("$.value").value(42));
        postJson("/cas", "{\"key\":\"missing\",\"expected\":null,\"new\":1}")
            .andExpect(status().isNotFound()).andExpect(jsonPath("$.error").value("not_found"));
        postJson("/cas", "{\"key\":\"k\",\"expected\":42}").andExpect(status().is(422));
        postJson("/cas", "{\"key\":\"k\",\"expected\":true,\"new\":null}")
            .andExpect(status().is(412)).andExpect(jsonPath("$.error").value("mismatch"));
        String token = "{\"key\":\"k\",\"owner_id\":\"private-token\"";
        for (String ttl : new String[]{"0", "-1", "86400.0001", "null", "true", "\"1\""}) {
            postJson("/lock", token + ",\"ttl\":" + ttl + "}").andExpect(status().is(422))
                .andExpect(jsonPath("$.detail[0].loc[1]").value("ttl"));
        }
        postJson("/lock", token + ",\"ttl\":86400}").andExpect(status().isOk());
        postJson("/lock", token + ",\"ttl\":0.75}").andExpect(status().isOk());
        assertThat(mvc.perform(get("/log")).andReturn().getResponse().getContentAsString())
            .doesNotContain("private-token");
        postJson("/release", token.replace("private-token", "other") + "}").andExpect(status().is(412));
        postJson("/release", token + "}").andExpect(status().isOk());
        postJson("/release", token + "}").andExpect(jsonPath("$.error").value("owner_retired"));
        mvc.perform(get("/query").param("key","k")).andExpect(jsonPath("$.value").value(42));
        postJson(
            "/raft/request-vote",
            "{\"term\":0,\"candidateId\":\"peer\",\"lastLogIndex\":0,\"lastLogTerm\":0}")
            .andExpect(status().isOk()).andExpect(jsonPath("$.voteGranted").value(false));
        postJson(
            "/raft/append-entries",
            "{\"term\":2,\"leaderId\":\"peer\",\"prevLogIndex\":2,\"prevLogTerm\":1,"
            + "\"entries\":[],\"leaderCommit\":2}")
            .andExpect(status().isOk()).andExpect(jsonPath("$.success").value(true));
        postJson("/entries", "{\"command\":\"redirect\"}")
            .andExpect(status().isConflict()).andExpect(jsonPath("$.leaderId").value("peer"));
        mvc.perform(post("/raft/append-entries").contentType("application/json")
                .content("{\"term\":2,\"leaderId\":\"peer\",\"prevLogIndex\":0,\"prevLogTerm\":0,"
                         + "\"entries\":[{\"index\":3,\"term\":2,\"command\":\"gap\"}],\"leaderCommit\":0}"))
            .andExpect(status().isBadRequest());
        mvc.perform(get("/status")).andExpect(jsonPath("$.role").value("FOLLOWER"))
            .andExpect(jsonPath("$.term").value(2)).andExpect(jsonPath("$.leaderId").value("peer"));
    }

    private ResultActions postJson(String path, String body) throws Exception {
        return mvc.perform(post(path).contentType("application/json").content(body))
            .andExpect(request().asyncNotStarted());
    }
}
