package com.raft_consensus.core;

/**
 * Represents a single entry in the RAFT replicated log.
 * This is a plain Java object — no framework dependency.
 */
public class RaftLogEntry {

    private final int term;
    private final int index;
    private final String command;   // e.g., "SET mykey myvalue" or "DELETE mykey"

    public RaftLogEntry(int term, int index, String command) {
        this.term = term;
        this.index = index;
        this.command = command;
    }

    public int getTerm() {
        return term;
    }

    public int getIndex() {
        return index;
    }

    public String getCommand() {
        return command;
    }

    @Override
    public String toString() {
        return String.format("LogEntry{term=%d, index=%d, cmd='%s'}", term, index, command);
    }
}
