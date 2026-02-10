package com.raft_consensus.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Configuration for this RAFT node.
 * Values come from application.yml / environment variables.
 */
@Component
@ConfigurationProperties(prefix = "raft")
public class RaftProperties {

    /** Unique ID for this node (e.g., "node1") */
    private String nodeId;

    /** List of peer addresses in format "host:grpcPort" */
    private List<String> peers;

    /** Min election timeout in milliseconds */
    private int electionTimeoutMin = 1500;

    /** Max election timeout in milliseconds */
    private int electionTimeoutMax = 3000;

    /** Heartbeat interval in milliseconds */
    private int heartbeatInterval = 500;

    // --- Getters and Setters ---

    public String getNodeId() {
        return nodeId;
    }

    public void setNodeId(String nodeId) {
        this.nodeId = nodeId;
    }

    public List<String> getPeers() {
        return peers;
    }

    public void setPeers(List<String> peers) {
        this.peers = peers;
    }

    public int getElectionTimeoutMin() {
        return electionTimeoutMin;
    }

    public void setElectionTimeoutMin(int electionTimeoutMin) {
        this.electionTimeoutMin = electionTimeoutMin;
    }

    public int getElectionTimeoutMax() {
        return electionTimeoutMax;
    }

    public void setElectionTimeoutMax(int electionTimeoutMax) {
        this.electionTimeoutMax = electionTimeoutMax;
    }

    public int getHeartbeatInterval() {
        return heartbeatInterval;
    }

    public void setHeartbeatInterval(int heartbeatInterval) {
        this.heartbeatInterval = heartbeatInterval;
    }
}
