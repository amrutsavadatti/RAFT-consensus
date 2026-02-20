package com.raft_consensus.rest;

import com.raft_consensus.core.RaftLogEntry;
import com.raft_consensus.core.RaftNode;
import com.raft_consensus.core.NodeState;
import com.raft_consensus.core.RaftScheduler;
import com.raft_consensus.config.RaftProperties;
import org.springframework.web.bind.annotation.*;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * REST API to inspect the RAFT node's state.
 * This will also be used by the frontend visualization later.
 */
@RestController
@RequestMapping("/api")
@CrossOrigin(origins = "*")  // Allow frontend access
public class RaftController {

    private final RaftNode raftNode;
    private final RaftProperties properties;
    private final RaftScheduler scheduler;

    public RaftController(RaftNode raftNode, RaftProperties properties, RaftScheduler scheduler) {
        this.raftNode = raftNode;
        this.properties = properties;
        this.scheduler = scheduler;
    }

    /**
     * GET /api/status
     * Returns the current state of this RAFT node.
     */
    @GetMapping("/status")
    public Map<String, Object> getStatus() {
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("nodeId", raftNode.getNodeId());
        status.put("state", raftNode.getState().name());
        status.put("currentTerm", raftNode.getCurrentTerm());
        status.put("votedFor", raftNode.getVotedFor());
        status.put("leaderId", raftNode.getCurrentLeaderId());
        status.put("commitIndex", raftNode.getCommitIndex());
        status.put("lastApplied", raftNode.getLastApplied());
        status.put("logSize", raftNode.getLogEntries().size());
        status.put("storeSize", raftNode.getStateMachine().size());
        status.put("nextIndex", raftNode.getNextIndex());
        status.put("matchIndex", raftNode.getMatchIndex());
        status.put("peers", properties.getPeers());
        status.put("electionTimer", scheduler.getElectionTimerInfo());
        return status;
    }

    /**
     * POST /api/command
     * Submit a command to the leader. Returns error with leaderId if not leader.
     */
    @PostMapping("/command")
    public Map<String, Object> submitCommand(@RequestBody Map<String, String> body) {
        Map<String, Object> result = new LinkedHashMap<>();
        String command = body.get("command");

        if (command == null || command.isBlank()) {
            result.put("success", false);
            result.put("error", "Missing 'command' field");
            return result;
        }

        RaftLogEntry entry = raftNode.appendCommand(command);
        if (entry == null) {
            result.put("success", false);
            result.put("error", "Not the leader");
            result.put("leaderId", raftNode.getCurrentLeaderId());
            return result;
        }

        result.put("success", true);
        result.put("index", entry.getIndex());
        result.put("term", entry.getTerm());
        result.put("command", entry.getCommand());
        return result;
    }

    /**
     * GET /api/store
     * Returns the current state machine key-value contents.
     */
    @GetMapping("/store")
    public Map<String, String> getStore() {
        return raftNode.getStateMachine().getSnapshot();
    }

    /**
     * GET /api/log
     * Returns all log entries for this node — used by the frontend visualizer.
     */
    @GetMapping("/log")
    public List<Map<String, Object>> getLog() {
        return raftNode.getLogEntries().stream().map(e -> {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("index", e.getIndex());
            m.put("term", e.getTerm());
            m.put("command", e.getCommand());
            return m;
        }).collect(Collectors.toList());
    }

    /**
     * GET /api/health
     * Simple health check.
     */
    @GetMapping("/health")
    public Map<String, String> health() {
        return Map.of("status", "UP", "nodeId", raftNode.getNodeId());
    }
}
