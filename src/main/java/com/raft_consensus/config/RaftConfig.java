package com.raft_consensus.config;

import com.raft_consensus.core.RaftNode;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Wires up the core RAFT node as a Spring bean.
 */
@Configuration
public class RaftConfig {

    @Bean
    public RaftNode raftNode(RaftProperties properties) {
        return new RaftNode(properties.getNodeId(), properties.getPeers());
    }
}
