package ru.nsu.raft.node;

import ru.nsu.raft.node.logger.LogEntry;
import tools.jackson.databind.*;
import tools.jackson.databind.json.JsonMapper;
import java.util.*;

public final class StateMachine {
    private static final JsonMapper JSON = JsonMapper.builder()
        .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS).build();

    public record Lease(String owner, long version, long nanos) {}
    private record Token(String key, String owner) {}

    private final Map<String, String> values = new HashMap<>();
    private final Map<String, Lease> leases = new HashMap<>();
    private final Set<Token> retired = new HashSet<>();
    private long lastApplied;

    public long lastApplied() { return lastApplied; }
    public String get(String key) { return values.get(key); }
    public Map<String, Lease> leases() { return Collections.unmodifiableMap(leases); }

    public ApplyResult apply(LogEntry entry) {
        if (entry.index() != lastApplied + 1) throw new IllegalStateException("Non-sequential apply");
        String error = switch (entry.operation()) {
            case Command.Put(var key, var json) -> {
                values.put(key, json);
                yield null;
            }
            case Command.Cas(var key, var expected, var replacement) -> {
                if (!values.containsKey(key)) yield "not_found";
                if (!equal(JSON.readTree(values.get(key)), JSON.readTree(expected))) yield "mismatch";
                values.put(key, replacement);
                yield null;
            }
            case Command.LeaseCommand command -> lease(command, entry.index());
            case null, default -> null;
        };
        lastApplied = entry.index();
        return new ApplyResult(lastApplied, entry.term(), error);
    }

    private String lease(Command.LeaseCommand command, long index) {
        String key = command.key();
        String owner = command.owner();
        Token token = new Token(key, owner);
        Lease active = leases.get(key);
        if (command instanceof Command.Lock lock) {
            if (retired.contains(token)) return "owner_retired";
            if (active != null && !owner.equals(active.owner())) return "lease_held";
            leases.put(key, new Lease(owner, index, lock.nanos()));
            return null;
        }
        if (command instanceof Command.Release release) {
            if (active == null || !owner.equals(active.owner())) return "owner_retired";
            if (active.version() != release.version()) return "lease_changed";
        } else if (command instanceof Command.Expire expire &&
            (active == null || !owner.equals(active.owner()) || active.version() != expire.version())) {
            return null;
        }
        leases.remove(key);
        retired.add(token);
        return null;
    }

    private static boolean equal(JsonNode a, JsonNode b) {
        if (a.isNumber() && b.isNumber()) return a.decimalValue().compareTo(b.decimalValue()) == 0;
        if (a.getNodeType() != b.getNodeType() || a.size() != b.size()) return false;
        if (a.isArray()) {
            for (int i = 0; i < a.size(); i++) if (!equal(a.get(i), b.get(i))) return false;
            return true;
        }
        if (a.isObject()) {
            for (String key : a.propertyNames()) if (!b.has(key) || !equal(a.get(key), b.get(key))) return false;
            return true;
        }
        return a.equals(b);
    }
}
