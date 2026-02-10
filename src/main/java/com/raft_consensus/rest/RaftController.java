package com.raft_consensus.rest;

import com.raft_consensus.core.RaftNode;
import com.raft_consensus.config.RaftProperties;
import org.springframework.web.bind.annotation.*;

import java.util.LinkedHashMap;
import java.util.Map;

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

    public RaftController(RaftNode raftNode, RaftProperties properties) {
        this.raftNode = raftNode;
        this.properties = properties;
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
        status.put("logSize", raftNode.getLogEntries().size());
        status.put("peers", properties.getPeers());
        return status;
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
