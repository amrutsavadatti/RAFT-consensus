package com.raft_consensus.websocket;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.raft_consensus.config.RaftProperties;
import com.raft_consensus.core.RaftNode;
import com.raft_consensus.core.RaftScheduler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Pushes the full node state (status + log + store) to all WebSocket clients
 * every 300 ms — 5× more responsive than the old 1.5 s REST poll.
 * The message schema is a superset of the REST /api/status + /api/log + /api/store responses,
 * so the frontend can drop all polling calls.
 */
@Component
public class RaftWebSocketBroadcaster {

    private static final Logger log = LoggerFactory.getLogger(RaftWebSocketBroadcaster.class);

    private final RaftWebSocketHandler handler;
    private final RaftNode raftNode;
    private final RaftScheduler scheduler;
    private final RaftProperties properties;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public RaftWebSocketBroadcaster(RaftWebSocketHandler handler,
                                     RaftNode raftNode,
                                     RaftScheduler scheduler,
                                     RaftProperties properties) {
        this.handler = handler;
        this.raftNode = raftNode;
        this.scheduler = scheduler;
        this.properties = properties;
    }

    @Scheduled(fixedRate = 300)
    public void broadcast() {
        if (handler.getSessionCount() == 0) return;
        try {
            handler.broadcast(objectMapper.writeValueAsString(buildPayload()));
        } catch (Exception e) {
            log.warn("WebSocket broadcast failed: {}", e.getMessage());
        }
    }

    private Map<String, Object> buildPayload() {
        Map<String, Object> msg = new LinkedHashMap<>();

        // ── Status (mirrors /api/status) ──────────────────────────────
        msg.put("nodeId",       raftNode.getNodeId());
        msg.put("state",        raftNode.getState().name());
        msg.put("currentTerm",  raftNode.getCurrentTerm());
        msg.put("votedFor",     raftNode.getVotedFor());
        msg.put("leaderId",     raftNode.getCurrentLeaderId());
        msg.put("commitIndex",  raftNode.getCommitIndex());
        msg.put("lastApplied",  raftNode.getLastApplied());
        msg.put("logSize",      raftNode.getLogEntries().size());
        msg.put("storeSize",    raftNode.getStateMachine().size());
        msg.put("nextIndex",    raftNode.getNextIndex());
        msg.put("matchIndex",   raftNode.getMatchIndex());
        msg.put("peers",        properties.getPeers());
        msg.put("electionTimer", scheduler.getElectionTimerInfo());

        // ── Log entries (mirrors /api/log) ────────────────────────────
        List<Map<String, Object>> logList = raftNode.getLogEntries().stream()
                .map(e -> {
                    Map<String, Object> entry = new LinkedHashMap<>();
                    entry.put("index",   e.getIndex());
                    entry.put("term",    e.getTerm());
                    entry.put("command", e.getCommand());
                    return entry;
                })
                .collect(Collectors.toList());
        msg.put("log", logList);

        // ── KV store (mirrors /api/store) ─────────────────────────────
        msg.put("store", raftNode.getStateMachine().getSnapshot());

        return msg;
    }
}
