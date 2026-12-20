package ru.nsu.raft.node;

import ru.nsu.raft.node.logger.LogEntry;
import tools.jackson.databind.JsonNode;

import java.util.*;

import static ru.nsu.raft.config.JsonConfiguration.VALUES;

public final class StateMachine {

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
                if (!equal(VALUES.readTree(values.get(key)), VALUES.readTree(expected))) yield "mismatch";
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
        // Deep values must not consume one event-loop stack frame per nesting level.
        record Pair(JsonNode left, JsonNode right) {}
        var pending = new ArrayDeque<Pair>();
        pending.push(new Pair(a, b));
        while (!pending.isEmpty()) {
            var pair = pending.pop();
            var left = pair.left();
            var right = pair.right();
            if (left.getNodeType() != right.getNodeType() || left.size() != right.size()) return false;
            if (left.isNumber()) {
                if (left.decimalValue().compareTo(right.decimalValue()) != 0) return false;
            } else if (left.isArray()) {
                for (int i = 0; i < left.size(); i++) pending.push(new Pair(left.get(i), right.get(i)));
            } else if (left.isObject()) {
                for (String key : left.propertyNames()) {
                    if (!right.has(key)) return false;
                    pending.push(new Pair(left.get(key), right.get(key)));
                }
            } else if (!left.equals(right)) return false;
        }
        return true;
    }
}
