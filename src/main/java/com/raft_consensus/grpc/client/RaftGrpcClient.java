package com.raft_consensus.grpc.client;

import com.raft_consensus.grpc.*;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import com.raft_consensus.config.RaftProperties;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Manages gRPC channels and stubs to all peer RAFT nodes.
 * Each peer gets one persistent channel.
 */
@Component
public class RaftGrpcClient {

    private static final Logger log = LoggerFactory.getLogger(RaftGrpcClient.class);

    private final RaftProperties properties;

    /** Map of peer address -> blocking stub */
    private final Map<String, RaftServiceGrpc.RaftServiceBlockingStub> peerStubs = new HashMap<>();
    private final Map<String, ManagedChannel> channels = new HashMap<>();

    public RaftGrpcClient(RaftProperties properties) {
        this.properties = properties;
    }

    @PostConstruct
    public void init() {
        for (String peer : properties.getPeers()) {
            String[] parts = peer.split(":");
            String host = parts[0];
            int port = Integer.parseInt(parts[1]);

            ManagedChannel channel = ManagedChannelBuilder
                    .forAddress(host, port)
                    .usePlaintext()   // no TLS for internal cluster communication
                    .build();

            RaftServiceGrpc.RaftServiceBlockingStub stub = RaftServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(500, TimeUnit.MILLISECONDS);  // fail fast

            channels.put(peer, channel);
            peerStubs.put(peer, stub);
            log.info("[{}] Created gRPC channel to peer: {}", properties.getNodeId(), peer);
        }
    }

    /**
     * Send RequestVote RPC to a specific peer.
     * Returns null if the peer is unreachable.
     */
    public VoteResponse requestVote(String peerAddress, VoteRequest request) {
        try {
            // Create a new stub with fresh deadline for each call
            RaftServiceGrpc.RaftServiceBlockingStub stub = peerStubs.get(peerAddress)
                    .withDeadlineAfter(500, TimeUnit.MILLISECONDS);
            return stub.requestVote(request);
        } catch (StatusRuntimeException e) {
            log.warn("[{}] RequestVote to {} failed: {}", properties.getNodeId(), peerAddress, e.getStatus());
            return null;
        }
    }

    /**
     * Send AppendEntries RPC to a specific peer.
     * Returns null if the peer is unreachable.
     */
    public AppendEntriesResponse appendEntries(String peerAddress, AppendEntriesRequest request) {
        try {
            RaftServiceGrpc.RaftServiceBlockingStub stub = peerStubs.get(peerAddress)
                    .withDeadlineAfter(500, TimeUnit.MILLISECONDS);
            return stub.appendEntries(request);
        } catch (StatusRuntimeException e) {
            log.debug("[{}] AppendEntries to {} failed: {}", properties.getNodeId(), peerAddress, e.getStatus());
            return null;
        }
    }

    @PreDestroy
    public void shutdown() {
        for (Map.Entry<String, ManagedChannel> entry : channels.entrySet()) {
            log.info("Shutting down channel to {}", entry.getKey());
            entry.getValue().shutdown();
        }
    }
}
