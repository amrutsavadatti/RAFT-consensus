package com.raft_consensus.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Core RAFT node implementation.
 * This class is framework-agnostic — it knows nothing about Spring or gRPC.
 * All network communication is delegated to the RaftNodeListener interface.
 */
public class RaftNode {

    private static final Logger log = LoggerFactory.getLogger(RaftNode.class);

    // --- Identity ---
    private final String nodeId;
    private final List<String> peerIds;

    // --- Persistent State (on all servers) ---
    private int currentTerm = 0;
    private String votedFor = null;
    private final List<RaftLogEntry> logEntries = new ArrayList<>();

    // --- Volatile State (on all servers) ---
    private int commitIndex = 0;
    private int lastApplied = 0;

    // --- Volatile State (on leaders) ---
    private final Map<String, Integer> nextIndex = new HashMap<>();
    private final Map<String, Integer> matchIndex = new HashMap<>();

    // --- State Machine ---
    private final StateMachine stateMachine = new StateMachine();

    // --- Node State ---
    private NodeState state = NodeState.FOLLOWER;
    private String currentLeaderId = null;

    // --- Thread Safety ---
    private final ReentrantLock lock = new ReentrantLock();

    public RaftNode(String nodeId, List<String> peerIds) {
        this.nodeId = nodeId;
        this.peerIds = peerIds;
        log.info("[{}] RAFT node initialized with peers: {}", nodeId, peerIds);
    }

    // ===== REQUEST VOTE HANDLER =====
    /**
     * Called when this node receives a RequestVote RPC from a candidate.
     * Returns [term, voteGranted].
     */
    public VoteResult handleRequestVote(int candidateTerm, String candidateId,
                                         int lastLogIndex, int lastLogTerm) {
        lock.lock();
        try {
            log.info("[{}] Received RequestVote from {} (term={})", nodeId, candidateId, candidateTerm);

            // If candidate's term is stale, reject
            if (candidateTerm < currentTerm) {
                log.info("[{}] Rejecting vote for {} — stale term ({} < {})",
                        nodeId, candidateId, candidateTerm, currentTerm);
                return new VoteResult(currentTerm, false);
            }

            // If candidate has higher term, step down and update
            if (candidateTerm > currentTerm) {
                stepDown(candidateTerm);
            }

            // Grant vote if we haven't voted yet (or already voted for this candidate)
            // AND candidate's log is at least as up-to-date as ours
            boolean logIsUpToDate = isLogUpToDate(lastLogIndex, lastLogTerm);
            boolean canVote = (votedFor == null || votedFor.equals(candidateId)) && logIsUpToDate;

            if (canVote) {
                votedFor = candidateId;
                log.info("[{}] Granted vote to {} for term {}", nodeId, candidateId, currentTerm);
                return new VoteResult(currentTerm, true);
            } else {
                log.info("[{}] Denied vote to {} (votedFor={}, logUpToDate={})",
                        nodeId, candidateId, votedFor, logIsUpToDate);
                return new VoteResult(currentTerm, false);
            }
        } finally {
            lock.unlock();
        }
    }

    // ===== APPEND ENTRIES HANDLER =====
    /**
     * Called when this node receives an AppendEntries RPC from the leader.
     * Also serves as heartbeat when entries list is empty.
     * Returns [term, success].
     */
    public AppendResult handleAppendEntries(int leaderTerm, String leaderId,
                                             int prevLogIndex, int prevLogTerm,
                                             List<RaftLogEntry> entries, int leaderCommit) {
        lock.lock();
        try {
            // If leader's term is stale, reject
            if (leaderTerm < currentTerm) {
                log.debug("[{}] Rejecting AppendEntries from {} — stale term", nodeId, leaderId);
                return new AppendResult(currentTerm, false);
            }

            // Valid leader — reset election timeout (caller handles this)
            if (leaderTerm >= currentTerm) {
                stepDown(leaderTerm);
                currentLeaderId = leaderId;
            }

            // Log consistency check
            if (prevLogIndex > 0) {
                if (prevLogIndex > logEntries.size()) {
                    // We don't have the entry at prevLogIndex
                    return new AppendResult(currentTerm, false);
                }
                RaftLogEntry prevEntry = logEntries.get(prevLogIndex - 1); // 1-indexed
                if (prevEntry.getTerm() != prevLogTerm) {
                    // Conflict — delete this entry and everything after it
                    while (logEntries.size() >= prevLogIndex) {
                        logEntries.remove(logEntries.size() - 1);
                    }
                    return new AppendResult(currentTerm, false);
                }
            }

            // Append new entries (skip duplicates)
            for (RaftLogEntry entry : entries) {
                int idx = entry.getIndex();
                if (idx <= logEntries.size()) {
                    // Already have this index — check for conflict
                    if (logEntries.get(idx - 1).getTerm() != entry.getTerm()) {
                        // Conflict — remove from here onwards and append
                        while (logEntries.size() >= idx) {
                            logEntries.remove(logEntries.size() - 1);
                        }
                        logEntries.add(entry);
                    }
                    // else: same entry, skip
                } else {
                    logEntries.add(entry);
                }
            }

            // Update commit index
            if (leaderCommit > commitIndex) {
                commitIndex = Math.min(leaderCommit, logEntries.size());
            }

            // Apply committed entries to state machine
            applyCommitted();

            if (!entries.isEmpty()) {
                log.info("[{}] Appended {} entries from leader {}. Log size: {}",
                        nodeId, entries.size(), leaderId, logEntries.size());
            }

            return new AppendResult(currentTerm, true);
        } finally {
            lock.unlock();
        }
    }

    // ===== LOG REPLICATION (Leader) =====

    /**
     * Leader appends a client command to its own log.
     * Returns the entry if this node is the leader, null otherwise.
     */
    public RaftLogEntry appendCommand(String command) {
        lock.lock();
        try {
            if (state != NodeState.LEADER) {
                return null;
            }
            int index = logEntries.size() + 1;
            RaftLogEntry entry = new RaftLogEntry(currentTerm, index, command);
            logEntries.add(entry);
            log.info("[{}] Leader appended command: {} at index {}", nodeId, command, index);
            return entry;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns replication data for a specific peer: entries to send,
     * prevLogIndex, and prevLogTerm, based on nextIndex[peer].
     */
    public ReplicationData getReplicationData(String peerId) {
        lock.lock();
        try {
            int peerNextIndex = nextIndex.getOrDefault(peerId, logEntries.size() + 1);
            int prevLogIndex = peerNextIndex - 1;
            int prevLogTerm = 0;
            if (prevLogIndex > 0 && prevLogIndex <= logEntries.size()) {
                prevLogTerm = logEntries.get(prevLogIndex - 1).getTerm();
            }

            List<RaftLogEntry> entries = new ArrayList<>();
            for (int i = peerNextIndex; i <= logEntries.size(); i++) {
                entries.add(logEntries.get(i - 1));
            }

            return new ReplicationData(prevLogIndex, prevLogTerm, entries, commitIndex);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Handle response from a peer after sending AppendEntries.
     * On success: advance nextIndex/matchIndex, try to advance commitIndex.
     * On failure: decrement nextIndex to backtrack.
     */
    public void handleAppendEntriesResponse(String peerId, boolean success, int term, int lastEntryIndex) {
        lock.lock();
        try {
            // If peer has higher term, step down
            if (term > currentTerm) {
                stepDown(term);
                return;
            }

            if (state != NodeState.LEADER) {
                return;
            }

            if (success) {
                // Update nextIndex and matchIndex for this peer
                if (lastEntryIndex > 0) {
                    nextIndex.put(peerId, lastEntryIndex + 1);
                    matchIndex.put(peerId, lastEntryIndex);
                    log.debug("[{}] Peer {} replicated up to index {}. nextIndex={}, matchIndex={}",
                            nodeId, peerId, lastEntryIndex, lastEntryIndex + 1, lastEntryIndex);
                }
                advanceCommitIndex();
            } else {
                // Decrement nextIndex and retry on next heartbeat
                int current = nextIndex.getOrDefault(peerId, 1);
                nextIndex.put(peerId, Math.max(1, current - 1));
                log.debug("[{}] Peer {} rejected AppendEntries. Decremented nextIndex to {}",
                        nodeId, peerId, nextIndex.get(peerId));
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Find the highest N where a majority of servers have matchIndex >= N
     * and log[N].term == currentTerm. Set commitIndex = N.
     * (Raft paper Section 5.4.2 — safety guarantee)
     */
    private void advanceCommitIndex() {
        // Must be called while holding lock
        for (int n = logEntries.size(); n > commitIndex; n--) {
            if (logEntries.get(n - 1).getTerm() != currentTerm) {
                continue; // Only commit entries from current term
            }

            // Count how many servers have this entry (including leader)
            int replicatedCount = 1; // leader always has it
            for (String peer : peerIds) {
                if (matchIndex.getOrDefault(peer, 0) >= n) {
                    replicatedCount++;
                }
            }

            int majority = (peerIds.size() + 1) / 2 + 1;
            if (replicatedCount >= majority) {
                log.info("[{}] Advancing commitIndex from {} to {} (replicated on {}/{})",
                        nodeId, commitIndex, n, replicatedCount, peerIds.size() + 1);
                commitIndex = n;
                applyCommitted();
                break;
            }
        }
    }

    /**
     * Apply all committed but unapplied entries to the state machine.
     */
    private void applyCommitted() {
        while (lastApplied < commitIndex) {
            lastApplied++;
            RaftLogEntry entry = logEntries.get(lastApplied - 1);
            String result = stateMachine.apply(entry.getCommand());
            log.info("[{}] Applied entry {}: '{}' -> {}", nodeId, lastApplied, entry.getCommand(), result);
        }
    }

    // ===== STATE TRANSITIONS =====

    /**
     * Step down to follower state and update term.
     */
    private void stepDown(int newTerm) {
        if (newTerm > currentTerm) {
            currentTerm = newTerm;
            votedFor = null;
        }
        if (state != NodeState.FOLLOWER) {
            log.info("[{}] Stepping down to FOLLOWER (term={})", nodeId, newTerm);
            state = NodeState.FOLLOWER;
        }
    }

    /**
     * Transition to candidate state and start election.
     * Returns the new term this candidate is running for.
     */
    public int startElection() {
        lock.lock();
        try {
            currentTerm++;
            state = NodeState.CANDIDATE;
            votedFor = nodeId;   // vote for self
            currentLeaderId = null;
            log.info("[{}] Starting election for term {}", nodeId, currentTerm);
            return currentTerm;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Called when this candidate wins the election.
     * Initializes nextIndex and matchIndex for all peers (Raft paper Section 5.3).
     */
    public void becomeLeader() {
        lock.lock();
        try {
            state = NodeState.LEADER;
            currentLeaderId = nodeId;

            // Initialize leader volatile state
            int lastIndex = logEntries.size();
            for (String peer : peerIds) {
                nextIndex.put(peer, lastIndex + 1);
                matchIndex.put(peer, 0);
            }

            log.info("[{}] *** BECAME LEADER for term {} *** (nextIndex initialized to {})",
                    nodeId, currentTerm, lastIndex + 1);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Process a vote response during an election.
     * Returns true if the vote was counted (term matched).
     */
    public boolean processVoteResponse(int responseTerm, boolean voteGranted) {
        lock.lock();
        try {
            if (responseTerm > currentTerm) {
                stepDown(responseTerm);
                return false;
            }
            return voteGranted && responseTerm == currentTerm && state == NodeState.CANDIDATE;
        } finally {
            lock.unlock();
        }
    }

    // ===== LOG HELPERS =====

    private boolean isLogUpToDate(int candidateLastIndex, int candidateLastTerm) {
        int myLastTerm = getLastLogTerm();
        int myLastIndex = getLastLogIndex();

        if (candidateLastTerm != myLastTerm) {
            return candidateLastTerm > myLastTerm;
        }
        return candidateLastIndex >= myLastIndex;
    }

    public int getLastLogIndex() {
        return logEntries.size();
    }

    public int getLastLogTerm() {
        if (logEntries.isEmpty()) return 0;
        return logEntries.get(logEntries.size() - 1).getTerm();
    }

    // ===== GETTERS =====

    public String getNodeId() { return nodeId; }
    public int getCurrentTerm() { lock.lock(); try { return currentTerm; } finally { lock.unlock(); } }
    public NodeState getState() { lock.lock(); try { return state; } finally { lock.unlock(); } }
    public String getVotedFor() { lock.lock(); try { return votedFor; } finally { lock.unlock(); } }
    public String getCurrentLeaderId() { lock.lock(); try { return currentLeaderId; } finally { lock.unlock(); } }
    public int getCommitIndex() { lock.lock(); try { return commitIndex; } finally { lock.unlock(); } }
    public int getLastApplied() { lock.lock(); try { return lastApplied; } finally { lock.unlock(); } }
    public List<RaftLogEntry> getLogEntries() { lock.lock(); try { return new ArrayList<>(logEntries); } finally { lock.unlock(); } }
    public List<String> getPeerIds() { return peerIds; }
    public ReentrantLock getLock() { return lock; }
    public StateMachine getStateMachine() { return stateMachine; }
    public Map<String, Integer> getNextIndex() { lock.lock(); try { return new HashMap<>(nextIndex); } finally { lock.unlock(); } }
    public Map<String, Integer> getMatchIndex() { lock.lock(); try { return new HashMap<>(matchIndex); } finally { lock.unlock(); } }

    // ===== Inner Result/Data Classes =====

    public record VoteResult(int term, boolean voteGranted) {}
    public record AppendResult(int term, boolean success) {}
    public record ReplicationData(int prevLogIndex, int prevLogTerm, List<RaftLogEntry> entries, int leaderCommit) {}
}
