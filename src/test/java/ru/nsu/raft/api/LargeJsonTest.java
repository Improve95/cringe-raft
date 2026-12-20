package ru.nsu.raft.api;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;
import ru.nsu.raft.node.NodeRole;
import ru.nsu.raft.node.RaftNode;

import java.time.Duration;

import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = "RAFT_CONFIG=classpath:single-node.yaml")
@AutoConfigureMockMvc
@DirtiesContext
class LargeJsonTest {
    @Autowired
    private MockMvc mvc;
    @Autowired
    private RaftNode node;

    @Test
    void roundTripsAndComparesDeepJsonWithLongNamesAndNumbers() throws Exception {
        await().atMost(Duration.ofSeconds(8)).until(() -> node.snapshot().status().role() == NodeRole.LEADER);
        String value = "[".repeat(5000) + "{\"" + "a".repeat(70_000) + "\":" + "7".repeat(2000)
            + "}" + "]".repeat(5000);
        String body = "{\"key\":\"k\",\"value\":" + value + "}";
        mvc.perform(post("/query").contentType("application/json").content(body)).andExpect(status().isOk());
        mvc.perform(get("/query").param("key", "k")).andExpect(status().isOk()).andExpect(content().string(body));
        mvc.perform(post("/cas").contentType("application/json")
            .content("{\"key\":\"k\",\"expected\":" + value + ",\"new\":null}")).andExpect(status().isOk());
    }
}
