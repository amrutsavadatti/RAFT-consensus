package com.raft_consensus.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Simple in-memory key-value state machine.
 * Supports commands: SET key value, GET key, DELETE key
 */
public class StateMachine {

    private static final Logger log = LoggerFactory.getLogger(StateMachine.class);

    private final Map<String, String> store = new ConcurrentHashMap<>();

    /**
     * Apply a command to the state machine and return the result.
     */
    public String apply(String command) {
        if (command == null || command.isBlank()) {
            return "ERROR: empty command";
        }

        String[] parts = command.split("\\s+", 3);
        String op = parts[0].toUpperCase();

        switch (op) {
            case "SET":
                if (parts.length < 3) {
                    return "ERROR: SET requires key and value";
                }
                store.put(parts[1], parts[2]);
                return "OK";

            case "GET":
                if (parts.length < 2) {
                    return "ERROR: GET requires key";
                }
                String value = store.get(parts[1]);
                return value != null ? value : "NULL";

            case "DELETE":
                if (parts.length < 2) {
                    return "ERROR: DELETE requires key";
                }
                String removed = store.remove(parts[1]);
                return removed != null ? "OK" : "NULL";

            default:
                return "ERROR: unknown command: " + op;
        }
    }

    /**
     * Returns an unmodifiable snapshot of the current store.
     */
    public Map<String, String> getSnapshot() {
        return Collections.unmodifiableMap(new ConcurrentHashMap<>(store));
    }

    public int size() {
        return store.size();
    }
}
