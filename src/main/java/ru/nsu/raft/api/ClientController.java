package ru.nsu.raft.api;

import org.springframework.web.servlet.HandlerMapping;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.core.env.Environment;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import ru.nsu.raft.config.ClusterProperties;
import ru.nsu.raft.node.*;
import ru.nsu.raft.node.event.*;
import ru.nsu.raft.runtime.EventQueue;
import tools.jackson.core.JsonGenerator;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.SerializationContext;
import tools.jackson.databind.ValueSerializer;
import tools.jackson.databind.annotation.JsonSerialize;

import java.io.StringWriter;
import java.net.URI;
import java.util.*;
import java.util.concurrent.*;

import static ru.nsu.raft.config.JsonConfiguration.VALUES;

@RestController
public class ClientController {
    private final EventQueue queue;
    private final ClusterProperties cluster;
    private final Map<String, URI> addresses;

    public ClientController(EventQueue queue, ClusterProperties cluster, Environment env) {
        this.queue = queue;
        this.cluster = cluster;
        addresses = Binder.get(env).bind("raft.public-nodes", Bindable.mapOf(String.class, URI.class))
            .orElse(cluster.nodes());
        addresses.forEach(ClusterProperties.Peer::new);
    }

    private String route(HttpServletRequest request) {
        return request.getAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE).toString();
    }

    @GetMapping("/query")
    ResponseEntity<?> read(HttpServletRequest request) throws Exception {
        String key = request.getParameter("key");
        if (key == null || key.isEmpty()) return invalid("query", "key");
        var reply = new CompletableFuture<String>();
        queue.post(new ReadKey(key, reply));
        String json = reply.orTimeout(cluster.rpcTimeout().toMillis(), TimeUnit.MILLISECONDS).get();
        if (json == null) return error(404, "not_found");
        return ResponseEntity.ok(new QueryResponse(key, json));
    }

    private record QueryResponse(String key, @JsonSerialize(using = StoredJsonSerializer.class) String value) {}

    // Stream the encoded value into the HTTP response without rebuilding the tree.
    public static final class StoredJsonSerializer extends ValueSerializer<String> {
        @Override
        public void serialize(String json, JsonGenerator writer, SerializationContext context) {
            try (var parser = VALUES.createParser(json)) {
                parser.nextToken();
                writer.copyCurrentStructureExact(parser);
            }
        }
    }

    // Copy tokens iteratively: JsonNode.toString() uses its own default writer and depth limit.
    private static String encode(JsonNode value) {
        var output = new StringWriter();
        try (var writer = VALUES.createGenerator(output); var parser = VALUES.treeAsTokens(value)) {
            parser.nextToken();
            writer.copyCurrentStructureExact(parser);
        }
        return output.toString();
    }

    @PostMapping({"/query", "/cas", "/lock", "/release"})
    ResponseEntity<?> write(HttpServletRequest request) throws Exception {
        if (request.getContentType() == null ||
            !request.getContentType().split(";", 2)[0].trim().equalsIgnoreCase("application/json")) {
            return invalid("body", null);
        }
        JsonNode body;
        try {
            body = VALUES.readTree(request.getInputStream());
        } catch (tools.jackson.core.JacksonException e) {
            return invalid("body", null);
        }
        if (body == null || !body.isObject()) return invalid("body", null);
        if (!body.path("key").isString()) return invalid("body", "key");
        String key = body.get("key").stringValue();
        Command command;
        switch (route(request)) {
            case "/query" -> {
                if (!body.has("value")) return invalid("body", "value");
                command = new Command.Put(key, encode(body.get("value")));
            }
            case "/cas" -> {
                if (!body.has("expected")) return invalid("body", "expected");
                if (!body.has("new")) return invalid("body", "new");
                command = new Command.Cas(key, encode(body.get("expected")), encode(body.get("new")));
            }
            default -> {
                if (key.isEmpty()) return invalid("body", "key");
                var owner = body.path("owner_id");
                if (!owner.isString() || owner.stringValue().isEmpty()) return invalid("body", "owner_id");
                if (route(request).equals("/release")) {
                    command = new Command.Release(key, owner.stringValue(), 0);
                } else {
                    var ttl = body.path("ttl");
                    if (!ttl.isNumber() || ttl.decimalValue().signum() <= 0 ||
                        ttl.decimalValue().compareTo(java.math.BigDecimal.valueOf(86400)) > 0) return invalid("body", "ttl");
                    long nanos = ttl.decimalValue().movePointRight(9)
                        .setScale(0, java.math.RoundingMode.CEILING).longValueExact();
                    command = new Command.Lock(key, owner.stringValue(), nanos);
                }
            }
        }
        var reply = new CompletableFuture<ApplyResult>();
        queue.post(new ClientEntryReceived(command, reply));
        var result = reply.orTimeout(cluster.rpcTimeout().toMillis(), TimeUnit.MILLISECONDS).get();
        if (result.error() == null) return ResponseEntity.ok(Map.of("leader_log_index", result.index()));
        return error(switch (result.error()) {
            case "entry_lost" -> 409;
            case "not_found" -> 404;
            case "leader_not_ready" -> 503;
            default -> 412;
        }, result.error());
    }

    @ExceptionHandler(ExecutionException.class)
    ResponseEntity<?> failed(ExecutionException failure, HttpServletRequest request) throws ExecutionException {
        if (failure.getCause() instanceof NotLeaderException e) {
            String id = e.leaderId();
            if (id != null && cluster.hasPeer(id) && addresses.containsKey(id)) {
                String query = request.getQueryString();
                URI location = addresses.get(id).resolve(route(request) + (query == null ? "" : "?" + query));
                return ResponseEntity.status(307).location(location).build();
            }
        } else if (failure.getCause() instanceof TimeoutException) {
            if ("POST".equals(request.getMethod())) return error(503, "apply_timeout");
        } else throw failure;
        return error(503, "leader_unknown");
    }

    private ResponseEntity<?> invalid(String source, String field) {
        var loc = field == null ? List.of(source) : List.of(source, field);
        return ResponseEntity.status(422).body(Map.of("detail", List.of(Map.of(
            "loc", loc, "msg", "Missing or invalid input", "type", "value_error"))));
    }

    private ResponseEntity<?> error(int status, String code) {
        return ResponseEntity.status(status).body(Map.of("error", code));
    }
}
